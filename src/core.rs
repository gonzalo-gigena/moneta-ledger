//! PURE ledger + dispersion state machine (PLAN §3.3 step 4, §3.4).
//! No clocks, no IO: every decision and stored timestamp comes from the log message and its
//! log-append time, so replaying a partition reproduces exactly what clients were told.

use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use uuid::Uuid;

use crate::model::{
    Command, CorteMsg, Decision, EstadoDsp, EstadoTx, ResueltaMsg, Resultado, SCHEMA_V, Tipo,
    TxMsg, dispersion_id, hex, unhex16,
};

/// "No previous dispersion" bound (stands in for `-infinity`; no row is ever dated before it).
pub fn no_prev() -> NaiveDate {
    NaiveDate::from_ymd_opt(1900, 1, 1).expect("valid date")
}

pub const SALDO_INSUFICIENTE: &str = "saldo_insuficiente";

/// Membership oracle (PLAN §3.4): applied producer row `(fe, seq)` belongs to closed dispersion
/// with bounds `(f, h)` and previous bounds `(fp, hp)`.
pub fn member(fe: NaiveDate, seq: i64, f: NaiveDate, h: i64, fp: NaiveDate, hp: i64) -> bool {
    fe <= f && seq <= h && !(fe <= fp && seq <= hp)
}

#[derive(Debug, Clone, Copy)]
pub struct Ctx {
    pub offset: i64,
    /// Kafka LogAppendTime of the message.
    pub log_ts: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Poison(pub String);

/// One `dispersions` row, absolute.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dsp {
    pub dispersion_id: String,
    pub company_id: String,
    pub partition: i32,
    pub fecha: NaiveDate,
    pub estado: EstadoDsp,
    pub monto: i64,
    pub transacciones: i64,
    pub cargos_en_fecha: i64,
    pub hasta_seq: Option<i64>,
    pub prev_fecha: NaiveDate,
    pub prev_hasta_seq: i64,
    pub creada_en: DateTime<Utc>,
    pub cerrada_en: Option<DateTime<Utc>>,
    pub resuelta_en: Option<DateTime<Utc>>,
    pub payout_id: Option<String>,
}

/// One `transactions` (ledger) row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerRow {
    pub company_id: String,
    pub seq: i64,
    pub procesada_en: DateTime<Utc>,
    pub transaction_id: Uuid,
    pub tipo: Tipo,
    pub monto: i64,
    pub estado: EstadoTx,
    pub motivo: Option<String>,
    pub saldo_total_resultante: i64,
    pub ultima_transaccion_id: Uuid,
    pub fecha_creacion: Option<DateTime<Utc>>,
    pub fecha_disponibilidad: Option<NaiveDate>,
    pub fecha_efectiva: Option<NaiveDate>,
    pub dispersion_ref: Option<String>,
    pub payload_hash: Option<[u8; 16]>,
    pub recibida_en: Option<DateTime<Utc>>,
    pub kafka_offset: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    Ledger(LedgerRow),
    /// Absolute upsert keyed by (company_id, fecha); the last one per key in a batch wins.
    Dispersion(Dsp),
    /// Flattened carry: re-point `source`'s own carries to `target`, then record `source → target`.
    Carry {
        source: String,
        target: String,
        at_seq: i64,
    },
    Payout {
        dispersion_id: String,
        proximo_intento_en: DateTime<Utc>,
    },
    Conflicto {
        transaction_id: Uuid,
        company_id: String,
        payload_hash: [u8; 16],
        recibida_en: DateTime<Utc>,
        kafka_offset: i64,
    },
    /// Refund decision to publish after the commit.
    Decision(Decision),
}

/// A producer transaction already in the ledger (dedup).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Known {
    pub company_id: String,
    pub payload_hash: [u8; 16],
    pub estado: EstadoTx,
    pub motivo: Option<String>,
    pub saldo_total_resultante: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Company {
    pub seq: i64,
    pub saldo: i64,
    pub ultima_tx: Uuid,
    /// `proyectada` buckets by fecha.
    pub buckets: BTreeMap<NaiveDate, Dsp>,
    /// Bounds of the last dispersion with `hasta_seq` (any estado).
    pub prev: (NaiveDate, i64),
    /// Closed dispersions that may still receive a resolution.
    pub closed: HashMap<String, Dsp>,
}

impl Default for Company {
    fn default() -> Self {
        Company {
            seq: 0,
            saldo: 0,
            ultima_tx: Uuid::nil(),
            buckets: BTreeMap::new(),
            prev: (no_prev(), 0),
            closed: HashMap::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Partition {
    pub partition: i32,
    pub cerrado_hasta: NaiveDate,
    pub last_procesada_en: DateTime<Utc>,
    /// Loaded companies. The processor loads every company a message touches before `apply`
    /// (for `corte`: every company of the partition with an open bucket ≤ fecha).
    pub companies: BTreeMap<String, Company>,
    /// Dedup: ids already stored (loaded per batch) plus ids applied in this batch.
    pub known: HashMap<Uuid, Known>,
}

impl Partition {
    pub fn new(partition: i32, cerrado_hasta: NaiveDate, last_procesada_en: DateTime<Utc>) -> Self {
        Partition {
            partition,
            cerrado_hasta,
            last_procesada_en,
            companies: BTreeMap::new(),
            known: HashMap::new(),
        }
    }

    /// Next open dispersion date `N`.
    pub fn n(&self) -> NaiveDate {
        self.cerrado_hasta.succ_opt().expect("date in range")
    }
}

fn add(a: i64, b: i64) -> Result<i64, Poison> {
    a.checked_add(b)
        .ok_or_else(|| Poison("i64 overflow".into()))
}

fn internal_id(dispersion_id: &str, kind: &str) -> Uuid {
    Uuid::new_v5(
        &Uuid::NAMESPACE_OID,
        format!("{dispersion_id}:{kind}").as_bytes(),
    )
}

fn new_bucket(company_id: &str, partition: i32, fecha: NaiveDate, t: DateTime<Utc>) -> Dsp {
    Dsp {
        dispersion_id: dispersion_id(fecha, company_id),
        company_id: company_id.to_owned(),
        partition,
        fecha,
        estado: EstadoDsp::Proyectada,
        monto: 0,
        transacciones: 0,
        cargos_en_fecha: 0,
        hasta_seq: None,
        prev_fecha: no_prev(),
        prev_hasta_seq: 0,
        creada_en: t,
        cerrada_en: None,
        resuelta_en: None,
        payout_id: None,
    }
}

/// Applies one message. On `Err` the state may be partially mutated: discard it.
pub fn apply(p: &mut Partition, cmd: &Command, ctx: Ctx) -> Result<Vec<Effect>, Poison> {
    // Monotonic per partition, from the log, never a clock.
    let t = ctx
        .log_ts
        .max(p.last_procesada_en + TimeDelta::microseconds(1));
    let mut fx = Vec::new();
    match cmd {
        Command::Transaccion(m) => transaccion(p, m, ctx, t, &mut fx)?,
        Command::Corte(m) => corte(p, m, ctx, t, &mut fx)?,
        Command::DispersionResuelta(m) => resuelta(p, m, ctx, t, &mut fx)?,
    }
    p.last_procesada_en = t;
    Ok(fx)
}

fn decision(id: Uuid, k: &Known) -> Effect {
    Effect::Decision(Decision {
        v: SCHEMA_V,
        transaction_id: id,
        company_id: k.company_id.clone(),
        estado: match k.estado {
            EstadoTx::Aplicada => "aceptada".into(),
            EstadoTx::Rechazada => "rechazada".into(),
        },
        motivo: k.motivo.clone(),
        saldo_total_resultante_centavos: k.saldo_total_resultante,
        payload_hash: hex(&k.payload_hash),
    })
}

fn transaccion(
    p: &mut Partition,
    m: &TxMsg,
    ctx: Ctx,
    t: DateTime<Utc>,
    fx: &mut Vec<Effect>,
) -> Result<(), Poison> {
    let hash = unhex16(&m.payload_hash).ok_or_else(|| Poison("bad payload_hash".into()))?;
    if let Some(k) = p.known.get(&m.transaction_id) {
        if k.payload_hash != hash {
            fx.push(Effect::Conflicto {
                transaction_id: m.transaction_id,
                company_id: m.company_id.clone(),
                payload_hash: hash,
                recibida_en: m.recibida_en,
                kafka_offset: ctx.offset,
            });
        }
        if m.tipo == Tipo::Devolucion {
            // Stored decision with the stored hash: the gateway answers 200 or 409.
            fx.push(decision(m.transaction_id, k));
        }
        return Ok(());
    }

    let n = p.n();
    let partition = p.partition;
    let c = p.companies.entry(m.company_id.clone()).or_default();
    let monto = m.monto_centavos;
    let (estado, motivo, fe) = match m.tipo {
        Tipo::Cargo => (EstadoTx::Aplicada, None, Some(m.fecha_disponibilidad)),
        Tipo::Contracargo => (EstadoTx::Aplicada, None, Some(n)),
        Tipo::Devolucion if c.saldo - monto >= 0 => (EstadoTx::Aplicada, None, Some(n)),
        Tipo::Devolucion => (
            EstadoTx::Rechazada,
            Some(SALDO_INSUFICIENTE.to_owned()),
            None,
        ),
        _ => return Err(Poison("internal tipo from producer".into())),
    };
    if let Some(fe) = fe {
        let signed = m.tipo.sign() * monto;
        c.saldo = add(c.saldo, signed)?;
        let fecha = fe.max(n);
        let b = c
            .buckets
            .entry(fecha)
            .or_insert_with(|| new_bucket(&m.company_id, partition, fecha, t));
        b.monto = add(b.monto, signed)?;
        b.transacciones += 1;
        if m.tipo == Tipo::Cargo && fe == fecha {
            b.cargos_en_fecha = add(b.cargos_en_fecha, monto)?;
        }
        fx.push(Effect::Dispersion(b.clone()));
    }
    c.seq += 1;
    c.ultima_tx = m.transaction_id;
    fx.push(Effect::Ledger(LedgerRow {
        company_id: m.company_id.clone(),
        seq: c.seq,
        procesada_en: t,
        transaction_id: m.transaction_id,
        tipo: m.tipo,
        monto,
        estado,
        motivo: motivo.clone(),
        saldo_total_resultante: c.saldo,
        ultima_transaccion_id: m.transaction_id,
        fecha_creacion: Some(m.fecha_creacion),
        fecha_disponibilidad: Some(m.fecha_disponibilidad),
        fecha_efectiva: fe,
        dispersion_ref: None,
        payload_hash: Some(hash),
        recibida_en: Some(m.recibida_en),
        kafka_offset: ctx.offset,
    }));
    let k = Known {
        company_id: m.company_id.clone(),
        payload_hash: hash,
        estado,
        motivo,
        saldo_total_resultante: c.saldo,
    };
    if m.tipo == Tipo::Devolucion {
        fx.push(decision(m.transaction_id, &k));
    }
    p.known.insert(m.transaction_id, k);
    Ok(())
}

fn internal_row(
    c: &mut Company,
    company_id: &str,
    dsp: &Dsp,
    tipo: Tipo,
    kind: &str,
    t: DateTime<Utc>,
    offset: i64,
) -> Result<LedgerRow, Poison> {
    c.seq += 1;
    c.saldo = add(c.saldo, tipo.sign() * dsp.monto)?;
    Ok(LedgerRow {
        company_id: company_id.to_owned(),
        seq: c.seq,
        procesada_en: t,
        transaction_id: internal_id(&dsp.dispersion_id, kind),
        tipo,
        monto: dsp.monto,
        estado: EstadoTx::Aplicada,
        motivo: None,
        saldo_total_resultante: c.saldo,
        ultima_transaccion_id: c.ultima_tx,
        fecha_creacion: None,
        fecha_disponibilidad: None,
        fecha_efectiva: None,
        dispersion_ref: Some(dsp.dispersion_id.clone()),
        payload_hash: None,
        recibida_en: None,
        kafka_offset: offset,
    })
}

/// Moves a whole dispersion's amount into the bucket at `target` (flattened carry).
fn carry(
    c: &mut Company,
    partition: i32,
    source: &Dsp,
    target: NaiveDate,
    at_seq: i64,
    t: DateTime<Utc>,
    fx: &mut Vec<Effect>,
) -> Result<(), Poison> {
    let tb = c
        .buckets
        .entry(target)
        .or_insert_with(|| new_bucket(&source.company_id, partition, target, t));
    tb.monto = add(tb.monto, source.monto)?;
    tb.transacciones += source.transacciones;
    fx.push(Effect::Dispersion(tb.clone()));
    fx.push(Effect::Carry {
        source: source.dispersion_id.clone(),
        target: tb.dispersion_id.clone(),
        at_seq,
    });
    Ok(())
}

fn corte(
    p: &mut Partition,
    m: &CorteMsg,
    ctx: Ctx,
    t: DateTime<Utc>,
    fx: &mut Vec<Effect>,
) -> Result<(), Poison> {
    // The cutoff for `fecha` is 01:00 UTC that day (A13); judged by log time, never a clock.
    let due = m.fecha.and_hms_opt(1, 0, 0).expect("time").and_utc();
    if ctx.log_ts < due {
        // A sender with a fast clock (TESTING §10.1 option b): ignore it so the partition keeps
        // moving; a correct sender re-emits this corte once its cutoff has arrived.
        metrics::counter!("moneta_corte_future_ignored_total").increment(1);
        tracing::warn!(fecha = %m.fecha, log_date = %ctx.log_ts.date_naive(), "ignoring corte dated after its log date");
        return Ok(());
    }
    let partition = p.partition;
    while p.cerrado_hasta < m.fecha {
        let d = p.n();
        for (cid, c) in p.companies.iter_mut() {
            let Some(mut b) = c.buckets.remove(&d) else {
                continue;
            };
            b.hasta_seq = Some(c.seq);
            (b.prev_fecha, b.prev_hasta_seq) = c.prev;
            b.cerrada_en = Some(m.emitido_en);
            c.prev = (d, c.seq);
            if b.monto > 0 {
                b.estado = EstadoDsp::Cerrada;
                let row = internal_row(
                    c,
                    cid,
                    &b,
                    Tipo::ReservaDispersion,
                    "reserva",
                    t,
                    ctx.offset,
                )?;
                fx.push(Effect::Ledger(row));
                fx.push(Effect::Dispersion(b.clone()));
                fx.push(Effect::Payout {
                    dispersion_id: b.dispersion_id.clone(),
                    proximo_intento_en: t,
                });
                c.closed.insert(b.dispersion_id.clone(), b);
            } else {
                b.estado = EstadoDsp::Omitida;
                fx.push(Effect::Dispersion(b.clone()));
                let next = d.succ_opt().expect("date in range");
                carry(c, partition, &b, next, c.seq + 1, t, fx)?;
            }
        }
        p.cerrado_hasta = d;
    }
    Ok(())
}

fn resuelta(
    p: &mut Partition,
    m: &ResueltaMsg,
    ctx: Ctx,
    t: DateTime<Utc>,
    fx: &mut Vec<Effect>,
) -> Result<(), Poison> {
    let n = p.n();
    let partition = p.partition;
    let unknown = || {
        Poison(format!(
            "resolution for unknown or open dispersion {}",
            m.dispersion_id
        ))
    };
    let c = p.companies.get_mut(&m.company_id).ok_or_else(unknown)?;
    let mut d = c
        .closed
        .get(&m.dispersion_id)
        .cloned()
        .ok_or_else(unknown)?;
    match (d.estado, m.resultado) {
        (EstadoDsp::Pagada, Resultado::Pagada) | (EstadoDsp::Fallida, Resultado::Fallida) => {
            return Ok(());
        }
        (EstadoDsp::Cerrada, Resultado::Pagada) => {
            d.estado = EstadoDsp::Pagada;
            d.payout_id = m.payout_id.clone();
            d.resuelta_en = Some(m.resuelta_en);
            fx.push(Effect::Dispersion(d.clone()));
        }
        (EstadoDsp::Cerrada, Resultado::Fallida) => {
            d.estado = EstadoDsp::Fallida;
            d.resuelta_en = Some(m.resuelta_en);
            let row = internal_row(
                c,
                &m.company_id,
                &d,
                Tipo::ReversoDispersion,
                "reverso",
                t,
                ctx.offset,
            )?;
            fx.push(Effect::Ledger(row));
            fx.push(Effect::Dispersion(d.clone()));
            let at = c.seq;
            carry(c, partition, &d, n, at, t, fx)?;
        }
        (e, r) => {
            return Err(Poison(format!(
                "resolution {} on {} dispersion {}",
                r.as_str(),
                e.as_str(),
                m.dispersion_id
            )));
        }
    }
    c.closed.insert(d.dispersion_id.clone(), d);
    Ok(())
}

/// Pure model of what `db.rs` stores and what the report selects. Tests compare the real
/// SQL against it (PLAN §3.4 invariants, TESTING D1/D11).
#[doc(hidden)]
pub mod oracle {
    use std::collections::BTreeMap;

    use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
    use uuid::Uuid;

    use super::{Ctx, Dsp, Effect, LedgerRow, Partition, apply, member, no_prev};
    use crate::model::{
        Command, CorteMsg, EstadoDsp, ResueltaMsg, Resultado, SCHEMA_V, Tipo, TxIn, TxMsg,
    };

    /// The effects folded the way db.rs writes them.
    #[derive(Default)]
    pub struct Model {
        pub rows: Vec<LedgerRow>,
        pub dsp: BTreeMap<String, Dsp>,
        pub carries: BTreeMap<String, (String, i64)>,
    }

    impl Model {
        pub fn fold(&mut self, fx: &[Effect]) {
            for e in fx {
                match e {
                    Effect::Ledger(r) => self.rows.push(r.clone()),
                    Effect::Dispersion(d) => {
                        self.dsp.insert(d.dispersion_id.clone(), d.clone());
                    }
                    Effect::Carry {
                        source,
                        target,
                        at_seq,
                    } => {
                        for v in self.carries.values_mut() {
                            if &v.0 == source {
                                *v = (target.clone(), *at_seq);
                            }
                        }
                        self.carries
                            .insert(source.clone(), (target.clone(), *at_seq));
                    }
                    _ => {}
                }
            }
        }

        /// Own rows of a dispersion (the report's A ∪ B), given the partition's next open date.
        pub fn own_rows(&self, d: &Dsp, n: NaiveDate) -> Vec<&LedgerRow> {
            let hwm = self
                .rows
                .iter()
                .filter(|r| r.company_id == d.company_id)
                .map(|r| r.seq)
                .max()
                .unwrap_or(0);
            self.rows
                .iter()
                .filter(|r| r.company_id == d.company_id)
                .filter_map(|r| r.fecha_efectiva.map(|fe| (r, fe)))
                .filter(|(r, fe)| match d.hasta_seq {
                    Some(h) => member(*fe, r.seq, d.fecha, h, d.prev_fecha, d.prev_hasta_seq),
                    None if d.fecha == n => {
                        // open bucket at N: prev = the company's last closed bounds
                        let (fp, hp) = self.prev_bounds(&d.company_id);
                        member(*fe, r.seq, n, hwm, fp, hp)
                    }
                    None => *fe == d.fecha,
                })
                .map(|(r, _)| r)
                .collect()
        }

        pub fn prev_bounds(&self, company: &str) -> (NaiveDate, i64) {
            self.dsp
                .values()
                .filter(|d| d.company_id == company && d.hasta_seq.is_some())
                .max_by_key(|d| d.fecha)
                .map_or((no_prev(), 0), |d| (d.fecha, d.hasta_seq.unwrap()))
        }

        pub fn chain_total(&self, d: &Dsp, n: NaiveDate) -> (i64, i64) {
            let mut members: Vec<&Dsp> = self
                .carries
                .iter()
                .filter(|(_, (t, _))| t == &d.dispersion_id)
                .map(|(s, _)| &self.dsp[s])
                .collect();
            members.push(d);
            members.iter().fold((0, 0), |(m, c), x| {
                let rows = self.own_rows(x, n);
                (
                    m + rows.iter().map(|r| r.tipo.sign() * r.monto).sum::<i64>(),
                    c + rows.len() as i64,
                )
            })
        }
    }

    /// One step of a generated history (TESTING D1/D11 and the core proptest).
    #[derive(Debug, Clone)]
    pub enum Op {
        Tx {
            company: usize,
            tipo: u8,
            monto: i64,
            fe_days: i64,
        },
        /// Redeliver an earlier producer message (dedup).
        Dup { back: usize },
        /// Close `skip` + 1 dates at once (multi-date catch-up when `skip > 0`).
        Corte { skip: u8 },
        /// Resolve a `cerrada` dispersion.
        Resolve { pick: usize, pagada: bool },
        /// Redeliver the same resolution of an already resolved dispersion (must be a no-op).
        Redeliver { pick: usize },
    }

    pub const COMPANIES: [&str; 8] = [
        "cmp_a", "cmp_b", "cmp_c", "cmp_d", "cmp_e", "cmp_f", "cmp_g", "cmp_h",
    ];

    /// Turns ops into log messages `(command, log_ts)`, starting with `start` as the next open date.
    /// Resolutions pick among dispersions that are resolvable at that point, so the history is
    /// valid (no poison); applying it from `Partition::new(_, start - 1, _)` reproduces the choices.
    pub fn history(ops: &[Op], start: NaiveDate) -> Vec<(Command, DateTime<Utc>)> {
        let mut p = Partition::new(0, start.pred_opt().expect("date"), DateTime::<Utc>::MIN_UTC);
        let mut day = start;
        let mut ms = 0;
        let mut sent: Vec<Command> = vec![];
        let mut out = vec![];
        let mut resolved: BTreeMap<String, (String, Resultado)> = BTreeMap::new();
        for op in ops {
            ms += 1;
            let at =
                day.and_hms_opt(1, 0, 0).expect("time").and_utc() + TimeDelta::milliseconds(ms);
            let cmd = match op {
                Op::Tx {
                    company,
                    tipo,
                    monto,
                    fe_days,
                } => {
                    let tx = TxIn {
                        transaction_id: Uuid::from_u128(sent.len() as u128 + 1),
                        company_id: COMPANIES[company % COMPANIES.len()].into(),
                        tipo: [Tipo::Cargo, Tipo::Devolucion, Tipo::Contracargo]
                            [*tipo as usize % 3],
                        monto_centavos: *monto,
                        fecha_creacion: at,
                        fecha_disponibilidad: day + TimeDelta::days(*fe_days),
                    };
                    let c = Command::Transaccion(TxMsg::new(&tx, at));
                    sent.push(c.clone());
                    c
                }
                Op::Dup { back } if !sent.is_empty() => {
                    sent[sent.len() - 1 - back % sent.len()].clone()
                }
                Op::Corte { skip } => {
                    let fecha = day + TimeDelta::days(i64::from(*skip));
                    let at = fecha.and_hms_opt(1, 0, 0).expect("time").and_utc()
                        + TimeDelta::milliseconds(ms);
                    day = fecha.succ_opt().expect("date");
                    let c = Command::Corte(CorteMsg {
                        v: SCHEMA_V,
                        fecha,
                        emitido_en: at,
                    });
                    apply(
                        &mut p,
                        &c,
                        Ctx {
                            offset: out.len() as i64,
                            log_ts: at,
                        },
                    )
                    .expect("valid history");
                    out.push((c, at));
                    continue;
                }
                Op::Resolve { pick, pagada } => {
                    let mut open: Vec<&Dsp> = p
                        .companies
                        .values()
                        .flat_map(|c| c.closed.values())
                        .filter(|d| d.estado == EstadoDsp::Cerrada)
                        .collect();
                    open.sort_by(|a, b| a.dispersion_id.cmp(&b.dispersion_id)); // `closed` is a HashMap
                    let Some(d) = (!open.is_empty()).then(|| open[pick % open.len()]) else {
                        continue;
                    };
                    let r = if *pagada {
                        Resultado::Pagada
                    } else {
                        Resultado::Fallida
                    };
                    resolved.insert(d.dispersion_id.clone(), (d.company_id.clone(), r));
                    resolution(&d.company_id, &d.dispersion_id, r, at)
                }
                Op::Redeliver { pick } if !resolved.is_empty() => {
                    let (id, (company, r)) = resolved
                        .iter()
                        .nth(pick % resolved.len())
                        .expect("in range");
                    resolution(company, id, *r, at)
                }
                Op::Dup { .. } | Op::Redeliver { .. } => continue,
            };
            apply(
                &mut p,
                &cmd,
                Ctx {
                    offset: out.len() as i64,
                    log_ts: at,
                },
            )
            .expect("valid history");
            out.push((cmd, at));
        }
        out
    }

    pub fn resolution(company: &str, id: &str, r: Resultado, at: DateTime<Utc>) -> Command {
        Command::DispersionResuelta(ResueltaMsg {
            v: SCHEMA_V,
            company_id: company.into(),
            dispersion_id: id.into(),
            resultado: r,
            payout_id: (r == Resultado::Pagada).then(|| format!("po_{id}")),
            motivo: (r == Resultado::Fallida).then(|| "payout_error".into()),
            resuelta_en: at,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::oracle::Model as Db;
    use super::*;
    use crate::model::{TxIn, TxMsg, parse_date, parse_ts};
    use proptest::prelude::*;

    fn d(s: &str) -> NaiveDate {
        parse_date(s).unwrap()
    }

    fn ts(day: NaiveDate, ms: i64) -> DateTime<Utc> {
        day.and_hms_opt(1, 0, 0).unwrap().and_utc() + TimeDelta::milliseconds(ms)
    }

    fn tx(
        id: u128,
        company: &str,
        tipo: Tipo,
        monto: i64,
        fecha_disp: NaiveDate,
        at: DateTime<Utc>,
    ) -> Command {
        let tx = TxIn {
            transaction_id: Uuid::from_u128(id),
            company_id: company.into(),
            tipo,
            monto_centavos: monto,
            fecha_creacion: at,
            fecha_disponibilidad: fecha_disp,
        };
        Command::Transaccion(TxMsg::new(&tx, at))
    }

    fn corte_cmd(fecha: NaiveDate, at: DateTime<Utc>) -> Command {
        Command::Corte(CorteMsg {
            v: 1,
            fecha,
            emitido_en: at,
        })
    }

    fn res(company: &str, id: &str, r: Resultado, at: DateTime<Utc>) -> Command {
        Command::DispersionResuelta(ResueltaMsg {
            v: 1,
            company_id: company.into(),
            dispersion_id: id.into(),
            resultado: r,
            payout_id: Some("po_1".into()),
            motivo: None,
            resuelta_en: at,
        })
    }

    struct Run {
        p: Partition,
        offset: i64,
        effects: Vec<Effect>,
    }

    impl Run {
        fn new(cerrado_hasta: NaiveDate) -> Self {
            Run {
                p: Partition::new(0, cerrado_hasta, DateTime::<Utc>::MIN_UTC),
                offset: 0,
                effects: vec![],
            }
        }
        fn go(&mut self, cmd: Command, at: DateTime<Utc>) -> Result<Vec<Effect>, Poison> {
            let fx = apply(
                &mut self.p,
                &cmd,
                Ctx {
                    offset: self.offset,
                    log_ts: at,
                },
            )?;
            self.offset += 1;
            self.effects.extend(fx.clone());
            Ok(fx)
        }
    }

    fn decisions(fx: &[Effect]) -> Vec<(String, i64)> {
        fx.iter()
            .filter_map(|e| match e {
                Effect::Decision(d) => Some((d.estado.clone(), d.saldo_total_resultante_centavos)),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn refund_rule_and_dedup() {
        let day = d("2026-12-01");
        let mut r = Run::new(d("2026-11-30"));
        r.go(
            tx(1, "cmp_a", Tipo::Cargo, 1000, d("2026-12-03"), ts(day, 1)),
            ts(day, 1),
        )
        .unwrap();
        let fx = r
            .go(
                tx(2, "cmp_a", Tipo::Devolucion, 1000, day, ts(day, 2)),
                ts(day, 2),
            )
            .unwrap();
        assert_eq!(decisions(&fx), vec![("aceptada".into(), 0)]);
        let fx = r
            .go(
                tx(3, "cmp_a", Tipo::Devolucion, 1, day, ts(day, 3)),
                ts(day, 3),
            )
            .unwrap();
        assert_eq!(decisions(&fx), vec![("rechazada".into(), 0)]);
        // duplicate refund → stored decision, no new row
        let fx = r
            .go(
                tx(2, "cmp_a", Tipo::Devolucion, 1000, day, ts(day, 2)),
                ts(day, 4),
            )
            .unwrap();
        assert_eq!(decisions(&fx), vec![("aceptada".into(), 0)]);
        assert!(!fx.iter().any(|e| matches!(e, Effect::Ledger(_))));
        // same id, different payload → conflicto, balance untouched
        let fx = r
            .go(
                tx(1, "cmp_a", Tipo::Cargo, 999, day, ts(day, 1)),
                ts(day, 5),
            )
            .unwrap();
        assert!(matches!(fx[..], [Effect::Conflicto { .. }]));
        let c = &r.p.companies["cmp_a"];
        assert_eq!((c.seq, c.saldo), (3, 0));
    }

    #[test]
    fn buckets_and_fecha_efectiva() {
        let day = d("2026-12-01");
        let mut r = Run::new(d("2026-11-30")); // N = 12-01
        r.go(
            tx(1, "cmp_a", Tipo::Cargo, 500, d("2026-12-03"), ts(day, 1)),
            ts(day, 1),
        )
        .unwrap();
        r.go(
            tx(2, "cmp_a", Tipo::Cargo, 300, day, ts(day, 2)),
            ts(day, 2),
        )
        .unwrap();
        r.go(
            tx(
                3,
                "cmp_a",
                Tipo::Contracargo,
                100,
                d("2026-12-03"),
                ts(day, 3),
            ),
            ts(day, 3),
        )
        .unwrap();
        let b = &r.p.companies["cmp_a"].buckets;
        assert_eq!(b[&day].monto, 200); // 300 - 100 (debits go to N)
        assert_eq!(b[&d("2026-12-03")].monto, 500);
        assert_eq!(b[&d("2026-12-03")].cargos_en_fecha, 500);
    }

    #[test]
    fn future_corte_is_ignored_not_poison() {
        let day = d("2026-12-01");
        let mut r = Run::new(d("2026-11-30"));
        r.go(
            tx(1, "cmp_a", Tipo::Cargo, 500, day, ts(day, 1)),
            ts(day, 1),
        )
        .unwrap();
        let fx = r
            .go(corte_cmd(d("2026-12-02"), ts(day, 2)), ts(day, 2))
            .unwrap();
        assert!(fx.is_empty());
        assert_eq!(r.p.cerrado_hasta, d("2026-11-30"));
        assert_eq!(r.p.companies["cmp_a"].buckets[&day].monto, 500);
    }

    #[test]
    fn corte_before_its_01_00_is_ignored() {
        let day = d("2026-12-01");
        let mut r = Run::new(d("2026-11-30"));
        let early = DateTime::parse_from_rfc3339("2026-12-01T00:59:59.999Z")
            .unwrap()
            .to_utc();
        r.go(tx(1, "cmp_a", Tipo::Cargo, 500, day, early), early)
            .unwrap();
        r.go(corte_cmd(day, early), early).unwrap();
        assert_eq!(
            r.p.cerrado_hasta,
            d("2026-11-30"),
            "00:59 must not close the 01:00 cutoff"
        );
        let on_time = DateTime::parse_from_rfc3339("2026-12-01T01:00:00Z")
            .unwrap()
            .to_utc();
        r.go(corte_cmd(day, on_time), on_time).unwrap();
        assert_eq!(r.p.cerrado_hasta, day);
    }

    #[test]
    fn corte_reserve_fail_restore_and_carry() {
        let day1 = d("2026-12-01");
        let day2 = d("2026-12-02");
        let mut r = Run::new(d("2026-11-30"));
        r.go(
            tx(1, "cmp_a", Tipo::Cargo, 1000, day1, ts(day1, -10)),
            ts(day1, -10),
        )
        .unwrap();
        r.go(
            tx(2, "cmp_b", Tipo::Cargo, 50, day1, ts(day1, -9)),
            ts(day1, -9),
        )
        .unwrap();
        r.go(
            tx(3, "cmp_b", Tipo::Contracargo, 80, day1, ts(day1, -8)),
            ts(day1, -8),
        )
        .unwrap();
        r.go(corte_cmd(day1, ts(day1, 0)), ts(day1, 0)).unwrap();
        let a = &r.p.companies["cmp_a"];
        assert_eq!(a.saldo, 0);
        assert_eq!(a.closed["dsp_20261201_cmp_a"].estado, EstadoDsp::Cerrada);
        let b = &r.p.companies["cmp_b"];
        assert_eq!(b.buckets[&day2].monto, -30); // omitida carried forward
        // idempotent corte
        assert!(
            r.go(corte_cmd(day1, ts(day1, 1)), ts(day1, 1))
                .unwrap()
                .is_empty()
        );
        // fail → restore + carry into N
        r.go(
            res(
                "cmp_a",
                "dsp_20261201_cmp_a",
                Resultado::Fallida,
                ts(day1, 2),
            ),
            ts(day1, 2),
        )
        .unwrap();
        let a = &r.p.companies["cmp_a"];
        assert_eq!(a.saldo, 1000);
        assert_eq!(a.buckets[&day2].monto, 1000);
        // same again → no-op; opposite → poison
        assert!(
            r.go(
                res(
                    "cmp_a",
                    "dsp_20261201_cmp_a",
                    Resultado::Fallida,
                    ts(day1, 3)
                ),
                ts(day1, 3)
            )
            .unwrap()
            .is_empty()
        );
        assert!(
            r.go(
                res(
                    "cmp_a",
                    "dsp_20261201_cmp_a",
                    Resultado::Pagada,
                    ts(day1, 4)
                ),
                ts(day1, 4)
            )
            .is_err()
        );
    }

    /// C1: A1 at the boundary.
    #[test]
    fn refund_boundary() {
        let day = d("2026-12-01");
        let mut r = Run::new(d("2026-11-30"));
        r.go(
            tx(1, "cmp_a", Tipo::Cargo, 100, day, ts(day, 1)),
            ts(day, 1),
        )
        .unwrap();
        let fx = r
            .go(
                tx(2, "cmp_a", Tipo::Devolucion, 101, day, ts(day, 2)),
                ts(day, 2),
            )
            .unwrap();
        assert_eq!(decisions(&fx), vec![("rechazada".into(), 100)]); // saldo − monto = −1
        let fx = r
            .go(
                tx(3, "cmp_a", Tipo::Devolucion, 100, day, ts(day, 3)),
                ts(day, 3),
            )
            .unwrap();
        assert_eq!(decisions(&fx), vec![("aceptada".into(), 0)]); // saldo − monto = 0
    }

    fn closed_one(monto: i64) -> Run {
        let day = d("2026-12-01");
        let mut r = Run::new(d("2026-11-30"));
        r.go(
            tx(1, "cmp_a", Tipo::Cargo, monto, day, ts(day, -10)),
            ts(day, -10),
        )
        .unwrap();
        r.go(corte_cmd(day, ts(day, 0)), ts(day, 0)).unwrap();
        r
    }

    /// C2: pagada → fallida is poison (the other direction is in `corte_reserve_fail_restore_and_carry`).
    #[test]
    fn paid_then_failed_is_poison() {
        let day = d("2026-12-01");
        let mut r = closed_one(500);
        r.go(
            res("cmp_a", "dsp_20261201_cmp_a", Resultado::Pagada, ts(day, 1)),
            ts(day, 1),
        )
        .unwrap();
        assert!(
            r.go(
                res("cmp_a", "dsp_20261201_cmp_a", Resultado::Pagada, ts(day, 2)),
                ts(day, 2)
            )
            .unwrap()
            .is_empty()
        );
        assert!(
            r.go(
                res(
                    "cmp_a",
                    "dsp_20261201_cmp_a",
                    Resultado::Fallida,
                    ts(day, 3)
                ),
                ts(day, 3)
            )
            .is_err()
        );
    }

    /// C2: a duplicate `fallida` after a later corte closed the carry target changes nothing.
    #[test]
    fn late_duplicate_failure_is_noop() {
        let (day1, day2) = (d("2026-12-01"), d("2026-12-02"));
        let mut r = closed_one(500);
        r.go(
            res(
                "cmp_a",
                "dsp_20261201_cmp_a",
                Resultado::Fallida,
                ts(day1, 1),
            ),
            ts(day1, 1),
        )
        .unwrap();
        r.go(corte_cmd(day2, ts(day2, 0)), ts(day2, 0)).unwrap(); // carry target 12-02 closes
        let before = r.p.clone();
        assert!(
            r.go(
                res(
                    "cmp_a",
                    "dsp_20261201_cmp_a",
                    Resultado::Fallida,
                    ts(day2, 1)
                ),
                ts(day2, 1)
            )
            .unwrap()
            .is_empty()
        );
        r.p.last_procesada_en = before.last_procesada_en;
        assert_eq!(r.p, before);
    }

    /// C3: resolutions for unknown, omitida or still-projected dispersions are poison.
    #[test]
    fn resolution_for_unresolvable_is_poison() {
        let day = d("2026-12-01");
        let mut r = Run::new(d("2026-11-30"));
        r.go(
            tx(1, "cmp_a", Tipo::Contracargo, 5, day, ts(day, -10)),
            ts(day, -10),
        )
        .unwrap(); // → omitida
        r.go(
            tx(2, "cmp_a", Tipo::Cargo, 5, d("2026-12-09"), ts(day, -9)),
            ts(day, -9),
        )
        .unwrap(); // stays proyectada
        r.go(corte_cmd(day, ts(day, 0)), ts(day, 0)).unwrap();
        for id in [
            "dsp_20261201_cmp_zz",
            "dsp_20261201_cmp_a",
            "dsp_20261209_cmp_a",
        ] {
            let company = if id.ends_with("zz") {
                "cmp_zz"
            } else {
                "cmp_a"
            };
            assert!(
                r.go(res(company, id, Resultado::Pagada, ts(day, 1)), ts(day, 1))
                    .is_err(),
                "{id}"
            );
        }
    }

    /// C4: overflow is poison, never a wrap (unreachable through validated input).
    #[test]
    fn overflow_is_poison() {
        let day = d("2026-12-01");
        let mut r = Run::new(d("2026-11-30"));
        r.go(
            tx(1, "cmp_a", Tipo::Cargo, i64::MAX, day, ts(day, 1)),
            ts(day, 1),
        )
        .unwrap();
        assert!(
            r.go(tx(2, "cmp_a", Tipo::Cargo, 1, day, ts(day, 2)), ts(day, 2))
                .is_err()
        );
    }

    /// C5: a company first seen after several closed dates uses the default prev bounds.
    #[test]
    fn company_first_seen_late() {
        let mut r = Run::new(d("2026-11-30"));
        for (i, day) in [d("2026-12-01"), d("2026-12-02")].into_iter().enumerate() {
            r.go(
                tx(i as u128 + 1, "cmp_old", Tipo::Cargo, 7, day, ts(day, -5)),
                ts(day, -5),
            )
            .unwrap();
            r.go(corte_cmd(day, ts(day, 0)), ts(day, 0)).unwrap();
        }
        let day3 = d("2026-12-03");
        r.go(
            tx(99, "cmp_new", Tipo::Cargo, 40, day3, ts(day3, -5)),
            ts(day3, -5),
        )
        .unwrap();
        r.go(
            tx(100, "cmp_new", Tipo::Contracargo, 15, day3, ts(day3, -4)),
            ts(day3, -4),
        )
        .unwrap();
        r.go(corte_cmd(day3, ts(day3, 0)), ts(day3, 0)).unwrap();
        let x = &r.p.companies["cmp_new"].closed["dsp_20261203_cmp_new"];
        assert_eq!(
            (x.prev_fecha, x.prev_hasta_seq, x.hasta_seq, x.monto),
            (no_prev(), 0, Some(2), 25)
        );
    }

    /// C7: a zero or negative bucket is omitida and carried, no reserve row.
    #[test]
    fn zero_and_negative_are_omitted() {
        let (day, day2) = (d("2026-12-01"), d("2026-12-02"));
        let mut r = Run::new(d("2026-11-30"));
        r.go(
            tx(1, "cmp_z", Tipo::Cargo, 10, day, ts(day, -3)),
            ts(day, -3),
        )
        .unwrap();
        r.go(
            tx(2, "cmp_z", Tipo::Contracargo, 10, day, ts(day, -2)),
            ts(day, -2),
        )
        .unwrap();
        r.go(
            tx(3, "cmp_n", Tipo::Contracargo, 3, day, ts(day, -1)),
            ts(day, -1),
        )
        .unwrap();
        let fx = r.go(corte_cmd(day, ts(day, 0)), ts(day, 0)).unwrap();
        assert!(
            !fx.iter()
                .any(|e| matches!(e, Effect::Ledger(_) | Effect::Payout { .. }))
        );
        let omitidas = fx
            .iter()
            .filter(|e| matches!(e, Effect::Dispersion(x) if x.estado == EstadoDsp::Omitida))
            .count();
        assert_eq!(omitidas, 2);
        assert_eq!(r.p.companies["cmp_z"].buckets[&day2].monto, 0);
        assert_eq!(r.p.companies["cmp_n"].buckets[&day2].monto, -3);
    }

    #[test]
    fn multi_date_catch_up_is_ascending() {
        let day = d("2026-12-05");
        let mut r = Run::new(d("2026-11-30"));
        r.go(
            tx(
                1,
                "cmp_a",
                Tipo::Contracargo,
                100,
                d("2026-12-01"),
                ts(d("2026-12-01"), 0),
            ),
            ts(d("2026-12-01"), 0),
        )
        .unwrap();
        r.go(
            tx(
                2,
                "cmp_a",
                Tipo::Cargo,
                300,
                d("2026-12-03"),
                ts(d("2026-12-01"), 1),
            ),
            ts(d("2026-12-01"), 1),
        )
        .unwrap();
        r.go(corte_cmd(day, ts(day, 0)), ts(day, 0)).unwrap();
        let a = &r.p.companies["cmp_a"];
        // 12-01 omitida(-100) → 12-02 omitida(-100) → 12-03: 300-100 = 200 cerrada
        assert_eq!(a.closed["dsp_20261203_cmp_a"].monto, 200);
        assert!(a.buckets.is_empty());
        assert_eq!(r.p.cerrado_hasta, day);
    }

    // ---------- property tests: invariants against the membership oracle ----------

    use super::oracle::{Op, history};

    pub(crate) fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            6 => (0..8usize, 0..3u8, 1..2000i64, -3..4i64).prop_map(|(company, tipo, monto, fe_days)| Op::Tx { company, tipo, monto, fe_days }),
            1 => (0..50usize).prop_map(|back| Op::Dup { back }),
            2 => prop_oneof![4 => Just(0u8), 1 => 1..3u8].prop_map(|skip| Op::Corte { skip }),
            2 => (0..10usize, any::<bool>()).prop_map(|(pick, pagada)| Op::Resolve { pick, pagada }),
            1 => (0..10usize).prop_map(|pick| Op::Redeliver { pick }),
        ]
    }

    /// Applies the generated history, checking the per-step invariants (PLAN §3.4).
    fn run(ops: &[Op]) -> (Vec<Effect>, Partition, Db) {
        let start = d("2026-12-01");
        let mut r = Run::new(start.pred_opt().unwrap());
        let mut db = Db::default();
        let mut running: BTreeMap<String, i64> = BTreeMap::new();
        for (cmd, at) in history(ops, start) {
            // C9 setup: before corte(D), avail = saldo − Σ cargos dated after D (only future cargos live there)
            let avail: Option<(NaiveDate, BTreeMap<String, i64>)> = match &cmd {
                Command::Corte(m) if m.fecha > r.p.cerrado_hasta => Some((
                    m.fecha,
                    r.p.companies
                        .iter()
                        .map(|(id, c)| {
                            let later: Vec<&Dsp> = c
                                .buckets
                                .range(m.fecha.succ_opt().unwrap()..)
                                .map(|(_, b)| b)
                                .collect();
                            for b in &later {
                                assert_eq!(
                                    b.monto, b.cargos_en_fecha,
                                    "bucket after D holds only its own cargos"
                                );
                            }
                            (
                                id.clone(),
                                c.saldo - later.iter().map(|b| b.cargos_en_fecha).sum::<i64>(),
                            )
                        })
                        .collect(),
                )),
                _ => None,
            };
            let fx = r.go(cmd, at).expect("no poison in generated history");
            db.fold(&fx);
            // invariant: saldo_total == Σ open buckets (incl. carries)
            for c in r.p.companies.values() {
                assert_eq!(c.saldo, c.buckets.values().map(|b| b.monto).sum::<i64>());
            }
            // C10: every row's saldo_total_resultante == running Σ of signed applied rows
            for e in &fx {
                if let Effect::Ledger(row) = e {
                    let s = running.entry(row.company_id.clone()).or_default();
                    if row.estado == EstadoTx::Aplicada {
                        *s += row.tipo.sign() * row.monto;
                    }
                    assert_eq!(
                        row.saldo_total_resultante, *s,
                        "saldo_total_resultante of {} seq {}",
                        row.company_id, row.seq
                    );
                }
            }
            // C9: what corte(D) pays (cerrada) plus what it carries out of D (omitida) == avail
            if let Some((fecha, avail)) = avail {
                for (company, avail) in avail {
                    let mine = fx.iter().filter_map(|e| match e {
                        Effect::Dispersion(x) if x.company_id == company => Some(x),
                        _ => None,
                    });
                    let (mut paid, mut omitted) = (0, 0);
                    for x in mine {
                        match x.estado {
                            EstadoDsp::Cerrada => paid += x.monto,
                            EstadoDsp::Omitida if x.fecha == fecha => {
                                assert!(x.monto <= 0, "omitida with positive monto");
                                omitted = x.monto;
                            }
                            _ => {}
                        }
                    }
                    assert_eq!(paid + omitted, avail, "corte {fecha} of {company}");
                }
            }
        }
        (r.effects, r.p, db)
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(300))]
        #[test]
        fn invariants(ops in prop::collection::vec(op(), 1..300)) {
            let (effects, p, db) = run(&ops);
            let n = p.n();
            // every dispersion still holding money (closed or open) == Σ its chain's rows
            for d in db.dsp.values() {
                if matches!(d.estado, EstadoDsp::Cerrada | EstadoDsp::Pagada | EstadoDsp::Proyectada) {
                    let (monto, count) = db.chain_total(d, n);
                    prop_assert_eq!(monto, d.monto, "monto of {}", d.dispersion_id);
                    prop_assert_eq!(count, d.transacciones, "transacciones of {}", d.dispersion_id);
                }
            }
            // every applied producer row is in exactly one dispersion once closed
            for r in db.rows.iter().filter(|r| r.fecha_efectiva.is_some()) {
                let fe = r.fecha_efectiva.unwrap();
                let hits = db.dsp.values().filter(|d| d.company_id == r.company_id)
                    .filter(|d| d.hasta_seq.is_some_and(|h| member(fe, r.seq, d.fecha, h, d.prev_fecha, d.prev_hasta_seq)))
                    .count();
                let closed_by_now = db.dsp.values().any(|d| d.company_id == r.company_id && d.hasta_seq.is_some_and(|h| h >= r.seq && d.fecha >= fe));
                prop_assert_eq!(hits, usize::from(closed_by_now), "row {} {}", r.company_id, r.seq);
            }
            // replay ⇒ identical effects and state
            let (effects2, p2, _) = run(&ops);
            prop_assert_eq!(effects, effects2);
            prop_assert_eq!(p, p2);
        }
    }

    #[test]
    fn decision_timestamps_come_from_log() {
        let at = parse_ts("2026-12-01T10:00:00.000Z").unwrap();
        let mut r = Run::new(d("2026-11-30"));
        r.go(tx(1, "cmp_a", Tipo::Cargo, 10, d("2026-12-01"), at), at)
            .unwrap();
        let fx = r
            .go(tx(2, "cmp_a", Tipo::Cargo, 10, d("2026-12-01"), at), at)
            .unwrap();
        let Effect::Ledger(row) = fx.iter().find(|e| matches!(e, Effect::Ledger(_))).unwrap()
        else {
            unreachable!()
        };
        assert_eq!(row.procesada_en, at + TimeDelta::microseconds(1)); // monotonic even with equal log time
    }
}
