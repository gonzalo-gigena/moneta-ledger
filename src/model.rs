//! Wire types, validation (CONTRACTS §0–§1), Kafka messages (§7), routing, payload hash.

use std::collections::BTreeMap;

use chrono::{DateTime, Days, NaiveDate, NaiveDateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use uuid::Uuid;

use crate::money::parse_importe;

pub const PARTITIONS: i32 = 64;
pub const TOPIC_COMMANDS: &str = "ledger.commands";
pub const TOPIC_DECISIONS: &str = "ledger.refund-decisions";
pub const DECISION_PARTITIONS: i32 = 8;

// ---------- enums ----------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Tipo {
    Cargo,
    Devolucion,
    Contracargo,
    ReservaDispersion,
    ReversoDispersion,
}

impl Tipo {
    pub fn as_str(self) -> &'static str {
        match self {
            Tipo::Cargo => "cargo",
            Tipo::Devolucion => "devolucion",
            Tipo::Contracargo => "contracargo",
            Tipo::ReservaDispersion => "reserva_dispersion",
            Tipo::ReversoDispersion => "reverso_dispersion",
        }
    }
    pub fn parse(s: &str) -> Option<Tipo> {
        Some(match s {
            "cargo" => Tipo::Cargo,
            "devolucion" => Tipo::Devolucion,
            "contracargo" => Tipo::Contracargo,
            "reserva_dispersion" => Tipo::ReservaDispersion,
            "reverso_dispersion" => Tipo::ReversoDispersion,
            _ => return None,
        })
    }
    /// +1 credits the company, -1 debits it.
    pub fn sign(self) -> i64 {
        match self {
            Tipo::Cargo | Tipo::ReversoDispersion => 1,
            _ => -1,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EstadoTx {
    Aplicada,
    Rechazada,
}

impl EstadoTx {
    pub fn as_str(self) -> &'static str {
        match self {
            EstadoTx::Aplicada => "aplicada",
            EstadoTx::Rechazada => "rechazada",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "aplicada" => Some(Self::Aplicada),
            "rechazada" => Some(Self::Rechazada),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EstadoDsp {
    Proyectada,
    Cerrada,
    Omitida,
    Pagada,
    Fallida,
}

impl EstadoDsp {
    pub fn as_str(self) -> &'static str {
        match self {
            EstadoDsp::Proyectada => "proyectada",
            EstadoDsp::Cerrada => "cerrada",
            EstadoDsp::Omitida => "omitida",
            EstadoDsp::Pagada => "pagada",
            EstadoDsp::Fallida => "fallida",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "proyectada" => Self::Proyectada,
            "cerrada" => Self::Cerrada,
            "omitida" => Self::Omitida,
            "pagada" => Self::Pagada,
            "fallida" => Self::Fallida,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Resultado {
    Pagada,
    Fallida,
}

impl Resultado {
    pub fn as_str(self) -> &'static str {
        match self {
            Resultado::Pagada => "pagada",
            Resultado::Fallida => "fallida",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "pagada" => Some(Self::Pagada),
            "fallida" => Some(Self::Fallida),
            _ => None,
        }
    }
}

// ---------- ids ----------

/// Canonical lowercase hyphenated UUID, version 1–8, RFC variant (rejects nil/max).
pub fn parse_uuid(s: &str) -> Option<Uuid> {
    let b = s.as_bytes();
    if b.len() != 36 {
        return None;
    }
    for (i, &c) in b.iter().enumerate() {
        let ok = match i {
            8 | 13 | 18 | 23 => c == b'-',
            14 => (b'1'..=b'8').contains(&c),
            19 => matches!(c, b'8' | b'9' | b'a' | b'b'),
            _ => c.is_ascii_digit() || (b'a'..=b'f').contains(&c),
        };
        if !ok {
            return None;
        }
    }
    Uuid::parse_str(s).ok()
}

pub fn valid_company_id(s: &str) -> bool {
    s.strip_prefix("cmp_").is_some_and(|r| {
        (1..=32).contains(&r.len()) && r.bytes().all(|b| b.is_ascii_alphanumeric())
    })
}

pub fn dispersion_id(fecha: NaiveDate, company_id: &str) -> String {
    format!("dsp_{}_{company_id}", fecha.format("%Y%m%d"))
}

/// `dsp_YYYYMMDD_cmp_…` → (fecha, company_id).
pub fn parse_dispersion_id(s: &str) -> Option<(NaiveDate, &str)> {
    let rest = s.strip_prefix("dsp_")?;
    let (d, company) = rest.split_at_checked(8)?;
    let company = company.strip_prefix('_')?;
    if !d.bytes().all(|b| b.is_ascii_digit()) || !valid_company_id(company) {
        return None;
    }
    Some((NaiveDate::parse_from_str(d, "%Y%m%d").ok()?, company))
}

/// Kafka partition of a company: `xxh3_64(company_id) % 64`. Immutable.
pub fn partition_for(company_id: &str) -> i32 {
    (xxhash_rust::xxh3::xxh3_64(company_id.as_bytes()) % PARTITIONS as u64) as i32
}

// ---------- time ----------

/// RFC 3339 UTC ending in `Z`, 0–6 fractional digits.
pub fn parse_ts(s: &str) -> Option<DateTime<Utc>> {
    let b = s.as_bytes();
    if b.len() < 20 || b[b.len() - 1] != b'Z' {
        return None;
    }
    let shape_ok = b[..19].iter().enumerate().all(|(i, &c)| match i {
        4 | 7 => c == b'-',
        10 => c == b'T',
        13 | 16 => c == b':',
        _ => c.is_ascii_digit(),
    });
    let frac = &b[19..b.len() - 1];
    let frac_ok = frac.is_empty()
        || (frac[0] == b'.'
            && (2..=7).contains(&frac.len())
            && frac[1..].iter().all(u8::is_ascii_digit));
    if !shape_ok || !frac_ok || &s[17..19] == "60" {
        return None;
    }
    let naive = NaiveDateTime::parse_from_str(&s[..s.len() - 1], "%Y-%m-%dT%H:%M:%S%.f").ok()?;
    Some(naive.and_utc())
}

pub fn parse_date(s: &str) -> Option<NaiveDate> {
    let b = s.as_bytes();
    let ok = b.len() == 10
        && b.iter().enumerate().all(|(i, &c)| {
            if i == 4 || i == 7 {
                c == b'-'
            } else {
                c.is_ascii_digit()
            }
        });
    if !ok {
        return None;
    }
    NaiveDate::parse_from_str(s, "%Y-%m-%d").ok()
}

/// Output: RFC 3339 UTC, exactly 3 fractional digits, `Z`.
pub fn fmt_ts(t: DateTime<Utc>) -> String {
    t.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
}

// ---------- ingest validation ----------

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldError {
    pub codigo: String,
    pub campo: Option<&'static str>,
    pub mensaje: String,
}

impl FieldError {
    fn new(codigo: &str, campo: &'static str, mensaje: impl Into<String>) -> Self {
        FieldError {
            codigo: codigo.into(),
            campo: Some(campo),
            mensaje: mensaje.into(),
        }
    }
}

/// A validated producer transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxIn {
    pub transaction_id: Uuid,
    pub company_id: String,
    pub tipo: Tipo,
    pub monto_centavos: i64,
    pub fecha_creacion: DateTime<Utc>,
    pub fecha_disponibilidad: NaiveDate,
}

const FIELDS: [&str; 6] = [
    "transaction_id",
    "company_id",
    "tipo",
    "monto",
    "fecha_creacion",
    "fecha_disponibilidad",
];

pub type RawObject = BTreeMap<String, Box<RawValue>>;

fn json_str(obj: &RawObject, campo: &'static str, codigo: &str) -> Result<String, FieldError> {
    let raw = obj
        .get(campo)
        .ok_or_else(|| FieldError::new(codigo, campo, format!("{campo} is required")))?;
    serde_json::from_str::<String>(raw.get())
        .map_err(|_| FieldError::new(codigo, campo, format!("{campo} must be a string")))
}

/// CONTRACTS §1 validation. `recibida_en` = gateway clock at arrival.
pub fn validate_tx(obj: &RawObject, recibida_en: DateTime<Utc>) -> Result<TxIn, FieldError> {
    if let Some(k) = obj.keys().find(|k| !FIELDS.contains(&k.as_str())) {
        return Err(FieldError {
            codigo: "campo_desconocido".into(),
            campo: None,
            mensaje: format!("unknown field {k}"),
        });
    }
    let transaction_id = parse_uuid(&json_str(obj, "transaction_id", "transaction_id_invalido")?)
        .ok_or_else(|| {
        FieldError::new(
            "transaction_id_invalido",
            "transaction_id",
            "transaction_id must be a canonical lowercase UUID",
        )
    })?;
    let company_id = json_str(obj, "company_id", "company_id_invalido")?;
    if !valid_company_id(&company_id) {
        return Err(FieldError::new(
            "company_id_invalido",
            "company_id",
            "company_id must match ^cmp_[A-Za-z0-9]{1,32}$",
        ));
    }
    let tipo = match json_str(obj, "tipo", "tipo_invalido")?.as_str() {
        "cargo" => Tipo::Cargo,
        "devolucion" => Tipo::Devolucion,
        "contracargo" => Tipo::Contracargo,
        _ => {
            return Err(FieldError::new(
                "tipo_invalido",
                "tipo",
                "tipo must be cargo, devolucion or contracargo",
            ));
        }
    };
    let monto_centavos = obj
        .get("monto")
        .and_then(|r| parse_importe(r.get()))
        .ok_or_else(|| {
            FieldError::new(
                "monto_invalido",
                "monto",
                "monto must be 0.01..9999999999.99 with exactly two decimals",
            )
        })?;
    let fc_err = || {
        FieldError::new(
            "fecha_creacion_invalida",
            "fecha_creacion",
            "fecha_creacion must be RFC 3339 UTC (Z) within [recibida_en - 30d, recibida_en + 5min]",
        )
    };
    let fecha_creacion = parse_ts(&json_str(obj, "fecha_creacion", "fecha_creacion_invalida")?)
        .ok_or_else(fc_err)?;
    if fecha_creacion < recibida_en - TimeDelta::days(30)
        || fecha_creacion > recibida_en + TimeDelta::minutes(5)
    {
        return Err(fc_err());
    }
    let fd_err = || {
        FieldError::new(
            "fecha_disponibilidad_invalida",
            "fecha_disponibilidad",
            "fecha_disponibilidad must be YYYY-MM-DD within [date(fecha_creacion), +365d]",
        )
    };
    let fecha_disponibilidad = parse_date(&json_str(
        obj,
        "fecha_disponibilidad",
        "fecha_disponibilidad_invalida",
    )?)
    .ok_or_else(fd_err)?;
    let fc_date = fecha_creacion.date_naive();
    if fecha_disponibilidad < fc_date || fecha_disponibilidad > fc_date + Days::new(365) {
        return Err(fd_err());
    }
    Ok(TxIn {
        transaction_id,
        company_id,
        tipo,
        monto_centavos,
        fecha_creacion,
        fecha_disponibilidad,
    })
}

/// Canonical hash of the parsed payload: `"12.20"` ≡ `12.20`, `.1Z` ≡ `.100Z`.
pub fn payload_hash(tx: &TxIn) -> [u8; 16] {
    let mut buf = Vec::with_capacity(96);
    buf.extend_from_slice(tx.transaction_id.as_bytes());
    buf.extend_from_slice(&(tx.company_id.len() as u32).to_le_bytes());
    buf.extend_from_slice(tx.company_id.as_bytes());
    buf.extend_from_slice(tx.tipo.as_str().as_bytes());
    buf.push(0);
    buf.extend_from_slice(&tx.monto_centavos.to_le_bytes());
    buf.extend_from_slice(&tx.fecha_creacion.timestamp_micros().to_le_bytes());
    buf.extend_from_slice(
        tx.fecha_disponibilidad
            .format("%Y-%m-%d")
            .to_string()
            .as_bytes(),
    );
    xxhash_rust::xxh3::xxh3_128(&buf).to_be_bytes()
}

pub fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

pub fn unhex16(s: &str) -> Option<[u8; 16]> {
    if s.len() != 32 {
        return None;
    }
    let mut out = [0u8; 16];
    for (i, o) in out.iter_mut().enumerate() {
        *o = u8::from_str_radix(s.get(2 * i..2 * i + 2)?, 16).ok()?;
    }
    Some(out)
}

// ---------- Kafka messages (CONTRACTS §7) ----------

pub const SCHEMA_V: u32 = 1;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Command {
    Transaccion(TxMsg),
    Corte(CorteMsg),
    DispersionResuelta(ResueltaMsg),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TxMsg {
    pub v: u32,
    pub recibida_en: DateTime<Utc>,
    pub transaction_id: Uuid,
    pub company_id: String,
    pub tipo: Tipo,
    pub monto_centavos: i64,
    pub fecha_creacion: DateTime<Utc>,
    pub fecha_disponibilidad: NaiveDate,
    pub payload_hash: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CorteMsg {
    pub v: u32,
    pub fecha: NaiveDate,
    pub emitido_en: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResueltaMsg {
    pub v: u32,
    pub company_id: String,
    pub dispersion_id: String,
    pub resultado: Resultado,
    pub payout_id: Option<String>,
    pub motivo: Option<String>,
    pub resuelta_en: DateTime<Utc>,
}

impl TxMsg {
    pub fn new(tx: &TxIn, recibida_en: DateTime<Utc>) -> Self {
        TxMsg {
            v: SCHEMA_V,
            recibida_en,
            transaction_id: tx.transaction_id,
            company_id: tx.company_id.clone(),
            tipo: tx.tipo,
            monto_centavos: tx.monto_centavos,
            fecha_creacion: tx.fecha_creacion,
            fecha_disponibilidad: tx.fecha_disponibilidad,
            payload_hash: hex(&payload_hash(tx)),
        }
    }
}

/// Decodes a `ledger.commands` payload. `Err` = poison (unparseable or unknown `v`).
pub fn decode_command(payload: &[u8]) -> Result<Command, String> {
    #[derive(Deserialize)]
    struct V {
        v: u32,
    }
    let v: V = serde_json::from_slice(payload).map_err(|e| format!("unparseable: {e}"))?;
    if v.v != SCHEMA_V {
        return Err(format!("unknown schema version v={}", v.v));
    }
    let cmd: Command = serde_json::from_slice(payload).map_err(|e| format!("unparseable: {e}"))?;
    let ok = match &cmd {
        Command::Transaccion(t) => {
            matches!(t.tipo, Tipo::Cargo | Tipo::Devolucion | Tipo::Contracargo)
                && (1..=crate::money::MAX_INPUT_CENTAVOS).contains(&t.monto_centavos)
                && valid_company_id(&t.company_id)
                && unhex16(&t.payload_hash).is_some()
        }
        Command::Corte(_) => true,
        Command::DispersionResuelta(r) => {
            parse_dispersion_id(&r.dispersion_id).is_some_and(|(_, c)| c == r.company_id)
        }
    };
    if ok {
        Ok(cmd)
    } else {
        Err("invalid field values".into())
    }
}

/// `ledger.refund-decisions` (CONTRACTS §7.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Decision {
    pub v: u32,
    pub transaction_id: Uuid,
    pub company_id: String,
    pub estado: String,
    pub motivo: Option<String>,
    pub saldo_total_resultante_centavos: i64,
    pub payload_hash: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn obj(json: &str) -> RawObject {
        serde_json::from_str(json).unwrap()
    }

    fn now() -> DateTime<Utc> {
        parse_ts("2026-12-01T14:32:10.140Z").unwrap()
    }

    const OK: &str = r#"{"transaction_id":"0193a5b2-7c1e-7d3a-9f10-5b2c8e4d6a01","company_id":"cmp_123","tipo":"cargo","monto":"12.20","fecha_creacion":"2026-12-01T14:32:10.123Z","fecha_disponibilidad":"2026-12-03"}"#;

    #[test]
    fn valid_tx() {
        let tx = validate_tx(&obj(OK), now()).unwrap();
        assert_eq!(tx.monto_centavos, 1220);
        assert_eq!(tx.tipo, Tipo::Cargo);
    }

    #[test]
    fn hash_is_canonical() {
        let a = validate_tx(&obj(OK), now()).unwrap();
        let b = validate_tx(
            &obj(&OK
                .replace(r#""12.20""#, "12.20")
                .replace(".123Z", ".123000Z")),
            now(),
        )
        .unwrap();
        assert_eq!(payload_hash(&a), payload_hash(&b));
        let c = validate_tx(&obj(&OK.replace("cargo", "contracargo")), now()).unwrap();
        assert_ne!(payload_hash(&a), payload_hash(&c));
    }

    #[test]
    fn rejections() {
        let cases = [
            (r#""cargo""#, r#""Cargo""#, "tipo_invalido"),
            (r#""cargo""#, r#""devolución""#, "tipo_invalido"),
            (r#""12.20""#, r#""12.2""#, "monto_invalido"),
            ("cmp_123", "cmp_", "company_id_invalido"),
            ("cmp_123", "CMP_1", "company_id_invalido"),
            (
                "0193a5b2-7c1e-7d3a-9f10-5b2c8e4d6a01",
                "0193A5B2-7C1E-7D3A-9F10-5B2C8E4D6A01",
                "transaction_id_invalido",
            ),
            (
                "0193a5b2-7c1e-7d3a-9f10-5b2c8e4d6a01",
                "00000000-0000-0000-0000-000000000000",
                "transaction_id_invalido",
            ),
            (
                "0193a5b2-7c1e-7d3a-9f10-5b2c8e4d6a01",
                "ffffffff-ffff-ffff-ffff-ffffffffffff",
                "transaction_id_invalido",
            ),
            (
                "2026-12-01T14:32:10.123Z",
                "2026-12-01T14:32:10.123+00:00",
                "fecha_creacion_invalida",
            ),
            (
                "2026-12-01T14:32:10.123Z",
                "2026-12-01T14:32:10.1234567Z",
                "fecha_creacion_invalida",
            ),
            (
                "2026-12-01T14:32:10.123Z",
                "2026-10-01T14:32:10.123Z",
                "fecha_creacion_invalida",
            ),
            (
                "2026-12-01T14:32:10.123Z",
                "2026-12-01T14:38:10.123Z",
                "fecha_creacion_invalida",
            ),
            ("2026-12-03", "2026-02-30", "fecha_disponibilidad_invalida"),
            ("2026-12-03", "2026-11-30", "fecha_disponibilidad_invalida"),
            ("2026-12-03", "2027-12-02", "fecha_disponibilidad_invalida"),
        ];
        for (from, to, code) in cases {
            let e = validate_tx(&obj(&OK.replacen(from, to, 1)), now()).unwrap_err();
            assert_eq!(e.codigo, code, "{to}");
        }
        let e = validate_tx(&obj(&OK.replace("}", r#","x":1}"#)), now()).unwrap_err();
        assert_eq!(e.codigo, "campo_desconocido");
        let e = validate_tx(&obj(&OK.replace(r#""tipo":"cargo","#, "")), now()).unwrap_err();
        assert_eq!(e.codigo, "tipo_invalido");
    }

    #[test]
    fn ts_and_dates() {
        assert!(parse_ts("2026-12-01T14:32:10Z").is_some());
        assert!(parse_ts("2026-12-01T14:32:10.1Z").is_some());
        assert!(parse_ts("2026-12-01t14:32:10Z").is_none());
        assert!(parse_ts("2026-12-01T14:32:60Z").is_none());
        assert_eq!(
            fmt_ts(parse_ts("2026-12-01T14:32:10.1Z").unwrap()),
            "2026-12-01T14:32:10.100Z"
        );
        assert!(parse_date("2026-2-01").is_none());
    }

    #[test]
    fn ids() {
        let d = parse_date("2026-12-02").unwrap();
        let id = dispersion_id(d, "cmp_123");
        assert_eq!(id, "dsp_20261202_cmp_123");
        assert_eq!(parse_dispersion_id(&id), Some((d, "cmp_123")));
        assert!((0..64).contains(&partition_for("cmp_123")));
    }

    #[test]
    fn command_round_trip() {
        let tx = validate_tx(&obj(OK), now()).unwrap();
        let msg = Command::Transaccion(TxMsg::new(&tx, now()));
        let bytes = serde_json::to_vec(&msg).unwrap();
        assert_eq!(decode_command(&bytes).unwrap(), msg);
        assert!(
            decode_command(br#"{"v":2,"kind":"corte"}"#)
                .unwrap_err()
                .contains("version")
        );
        assert!(decode_command(b"nope").is_err());
    }
}
