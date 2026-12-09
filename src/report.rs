//! Dispersion report (PLAN §3.7, CONTRACTS §5): A ∪ B keyset pages per dispersion of the
//! chain (carried-in first, oldest first), streamed as CSV, resumable.

use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use sqlx::Row;
use uuid::Uuid;

use crate::core::no_prev;
use crate::db::{DSP_COLS, dsp_from_row};
use crate::http::{ApiError, App, check_company, derived_estado, header_map, stream_body};
use crate::model::{EstadoDsp, Tipo, fmt_ts, parse_date};
use crate::money::{Importe, format_importe};

const PAGE: i64 = 10_000; // = the LIMIT in the page queries

/// Report part B page (future-dated rows that came due): index `(company_id, fecha_efectiva, seq)`.
pub const B_PAGE_SQL: &str = "SELECT transaction_id, tipo::text, monto_centavos, fecha_creacion, fecha_disponibilidad, seq, fecha_efectiva
   FROM transactions
  WHERE company_id=$1 AND fecha_efectiva IS NOT NULL
    AND fecha_efectiva > $2 AND fecha_efectiva <= $3 AND seq <= $4
    AND (fecha_efectiva, seq) > ($5, $6)
  ORDER BY fecha_efectiva, seq LIMIT 10000";

/// Report part A page (rows since the previous cut): PK `(company_id, seq, procesada_en)`.
pub const A_PAGE_SQL: &str = "SELECT transaction_id, tipo::text, monto_centavos, fecha_creacion, fecha_disponibilidad, seq, fecha_efectiva
   FROM transactions
  WHERE company_id=$1 AND fecha_efectiva IS NOT NULL
    AND seq > $2 AND seq <= $3 AND fecha_efectiva <= $4
  ORDER BY seq LIMIT 10000";

/// Row set of one dispersion of the chain:
/// B = `fe ∈ (b_from, b_to] ∧ seq ≤ b_seq` (ordered by fe, seq); A = `seq ∈ (a_from, a_to] ∧ fe ≤ a_fe` (by seq).
#[derive(Debug, Clone)]
struct Seg {
    id: String,
    b_from: NaiveDate,
    b_to: NaiveDate,
    b_seq: i64,
    a_from: i64,
    a_to: i64,
    a_fe: NaiveDate,
}

impl Seg {
    /// Closed dispersion `(f, h)` with previous bounds `(fp, hp)`; also the open bucket at `N` with `h = hwm`.
    fn bounded(id: String, f: NaiveDate, h: i64, fp: NaiveDate, hp: i64) -> Seg {
        Seg {
            id,
            b_from: fp,
            b_to: f,
            b_seq: hp.min(h),
            a_from: hp,
            a_to: h,
            a_fe: f,
        }
    }
    /// Open bucket after `N`: only rows with `fe = f`.
    fn future(id: String, f: NaiveDate, hwm: i64) -> Seg {
        Seg {
            id,
            b_from: f - TimeDelta::days(1),
            b_to: f,
            b_seq: hwm,
            a_from: 0,
            a_to: 0,
            a_fe: f,
        }
    }
}

struct Snapshot {
    estado: String,
    monto: i64,
    transacciones: i64,
    hwm: i64,
    chain: Vec<Seg>,
    lsn: String,
}

struct Cursor {
    hwm: i64,
    dispersion_id: String,
    fe: Option<NaiveDate>,
    seq: i64,
}

fn parse_cursor(s: &str) -> Option<Cursor> {
    let mut it = s.splitn(4, ':');
    let hwm = it.next()?.parse().ok().filter(|h: &i64| *h >= 0)?;
    let dispersion_id = it.next()?.to_owned();
    crate::model::parse_dispersion_id(&dispersion_id)?;
    let fe = match it.next()? {
        "-" => None,
        d => Some(parse_date(d)?),
    };
    let seq = it.next()?.parse().ok().filter(|s: &i64| *s >= 1)?;
    Some(Cursor {
        hwm,
        dispersion_id,
        fe,
        seq,
    })
}

/// `DSP_COLS` qualified with `d.` (the snapshot query joins `partition_state`, which also has `partition`).
static D_COLS: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    DSP_COLS
        .split(',')
        .map(|c| format!("d.{}", c.trim()))
        .collect::<Vec<_>>()
        .join(", ")
});

async fn snapshot(
    app: &App,
    company: &str,
    id: &str,
    resume_hwm: Option<i64>,
) -> Result<Snapshot, ApiError> {
    let lsn = app.db.current_lsn().await?;
    let (company, id) = (company.to_owned(), id.to_owned());
    let (main, carried) = app
        .db
        .read_at(&lsn, |mut c| {
            let (company, id) = (company.clone(), id.clone());
            async move {
                // One statement = one consistent snapshot of the bucket, partition and company hwm.
                let d_cols = &*D_COLS;
                let main = sqlx::query(&format!(
                    "SELECT {d_cols}, ps.cerrado_hasta, p.fase::text,
                            (SELECT seq FROM transactions t WHERE t.company_id=d.company_id ORDER BY seq DESC LIMIT 1),
                            pv.fecha, pv.hasta_seq
                       FROM dispersions d
                       JOIN partition_state ps ON ps.partition = d.partition
                       LEFT JOIN payouts p USING (dispersion_id)
                       LEFT JOIN LATERAL (SELECT fecha, hasta_seq FROM dispersions x
                                           WHERE x.company_id = d.company_id AND x.hasta_seq IS NOT NULL
                                           ORDER BY fecha DESC LIMIT 1) pv ON true
                      WHERE d.dispersion_id=$1 AND d.company_id=$2"
                ))
                .bind(&id)
                .bind(&company)
                .fetch_optional(&mut *c)
                .await?;
                let s_cols = d_cols.replace("d.", "s.");
                let carried = sqlx::query(&format!(
                    "SELECT {s_cols}, c.at_seq FROM carries c JOIN dispersions s ON s.dispersion_id = c.source
                      WHERE c.target=$1 ORDER BY s.fecha"
                ))
                .bind(&id)
                .fetch_all(&mut *c)
                .await?;
                Ok((main, carried))
            }
        })
        .await?;
    let main = main.ok_or_else(ApiError::not_found)?;
    let d = dsp_from_row(&main)?;
    let cerrado_hasta: NaiveDate = main.get(15);
    let fase: Option<String> = main.get(16);
    let latest: Option<i64> = main.get(17);
    let prev: (NaiveDate, i64) = (
        main.get::<Option<NaiveDate>, _>(18).unwrap_or_else(no_prev),
        main.get::<Option<i64>, _>(19).unwrap_or(0),
    );
    let estado = derived_estado(d.estado.as_str(), fase.as_deref());

    let mut chain = Vec::new();
    if let Some(h) = d.hasta_seq {
        if resume_hwm.is_some_and(|r| r != h) {
            return Err(ApiError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "cursor_invalido",
                "snapshot superseded (dispersion closed since); restart the download",
            ));
        }
        for r in &carried {
            let s = dsp_from_row(r)?;
            chain.push(Seg::bounded(
                s.dispersion_id,
                s.fecha,
                s.hasta_seq.unwrap_or(0),
                s.prev_fecha,
                s.prev_hasta_seq,
            ));
        }
        chain.push(Seg::bounded(
            d.dispersion_id.clone(),
            d.fecha,
            h,
            d.prev_fecha,
            d.prev_hasta_seq,
        ));
        // TESTING §10 decision 3: an unpaid dispersion (omitida/fallida) pays nothing; flattening
        // re-pointed what was carried through it, so its header is the rows it lists.
        let (monto, transacciones) = if matches!(d.estado, EstadoDsp::Omitida | EstadoDsp::Fallida)
        {
            totals(app, &company, &chain, &lsn).await?
        } else {
            (d.monto, d.transacciones)
        };
        return Ok(Snapshot {
            estado,
            monto,
            transacciones,
            hwm: h,
            chain,
            lsn,
        });
    }

    // proyectada: totals are recomputed from rows ≤ hwm so they always match the stream.
    // TESTING §10 decision 2: a fresh snapshot includes every carry, also one from an `omitida`
    // (at_seq = seq + 1, past hwm until the company's next row). A resumed download cannot tell
    // whether such a carry existed when it started, so it must restart.
    let hwm = resume_hwm.unwrap_or(latest.unwrap_or(0));
    for r in &carried {
        let at_seq: i64 = r.get(15);
        if resume_hwm.is_some() && at_seq > hwm {
            return Err(ApiError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "cursor_invalido",
                "snapshot superseded (a dispersion was carried in since); restart the download",
            ));
        }
        {
            let s = dsp_from_row(r)?;
            chain.push(Seg::bounded(
                s.dispersion_id,
                s.fecha,
                s.hasta_seq.unwrap_or(0),
                s.prev_fecha,
                s.prev_hasta_seq,
            ));
        }
    }
    let n = cerrado_hasta.succ_opt().expect("date");
    chain.push(if d.fecha == n {
        Seg::bounded(d.dispersion_id.clone(), n, hwm, prev.0, prev.1)
    } else {
        Seg::future(d.dispersion_id.clone(), d.fecha, hwm)
    });
    let (monto, transacciones) = totals(app, &company, &chain, &lsn).await?;
    debug_assert_eq!(d.estado, EstadoDsp::Proyectada);
    Ok(Snapshot {
        estado,
        monto,
        transacciones,
        hwm,
        chain,
        lsn,
    })
}

const SIGNED: &str = "CASE WHEN tipo = 'cargo' THEN monto_centavos ELSE -monto_centavos END";

async fn totals(
    app: &App,
    company: &str,
    chain: &[Seg],
    lsn: &str,
) -> Result<(i64, i64), ApiError> {
    let company = company.to_owned();
    let chain = chain.to_vec();
    Ok(app
        .db
        .read_at(lsn, |mut c| {
            let (company, chain) = (company.clone(), chain.clone());
            async move {
                let (mut m, mut n) = (0i64, 0i64);
                for s in &chain {
                    let b = sqlx::query(&format!(
                        "SELECT COALESCE(SUM({SIGNED}), 0)::int8, count(*) FROM transactions
                          WHERE company_id=$1 AND fecha_efectiva IS NOT NULL
                            AND fecha_efectiva > $2 AND fecha_efectiva <= $3 AND seq <= $4"
                    ))
                    .bind(&company)
                    .bind(s.b_from)
                    .bind(s.b_to)
                    .bind(s.b_seq)
                    .fetch_one(&mut *c)
                    .await?;
                    let a = sqlx::query(&format!(
                        "SELECT COALESCE(SUM({SIGNED}), 0)::int8, count(*) FROM transactions
                          WHERE company_id=$1 AND fecha_efectiva IS NOT NULL
                            AND seq > $2 AND seq <= $3 AND fecha_efectiva <= $4"
                    ))
                    .bind(&company)
                    .bind(s.a_from)
                    .bind(s.a_to)
                    .bind(s.a_fe)
                    .fetch_one(&mut *c)
                    .await?;
                    m += b.get::<i64, _>(0) + a.get::<i64, _>(0);
                    n += b.get::<i64, _>(1) + a.get::<i64, _>(1);
                }
                Ok((m, n))
            }
        })
        .await?)
}

pub async fn meta(
    State(app): State<Arc<App>>,
    Path((company, id)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    check_company(&company)?;
    let s = snapshot(&app, &company, &id, None).await?;
    #[derive(serde::Serialize)]
    struct View {
        dispersion_id: String,
        estado: String,
        monto: Importe,
        transacciones: i64,
        csv_url: String,
    }
    let csv_url = format!("/v1/companies/{company}/dispersions/{id}/report.csv");
    Ok(Json(View {
        dispersion_id: id,
        estado: s.estado,
        monto: Importe(s.monto),
        transacciones: s.transacciones,
        csv_url,
    })
    .into_response())
}

#[derive(serde::Deserialize)]
pub struct CsvQuery {
    despues_de: Option<String>,
}

pub async fn csv(
    State(app): State<Arc<App>>,
    Path((company, id)): Path<(String, String)>,
    Query(q): Query<CsvQuery>,
) -> Result<Response, ApiError> {
    check_company(&company)?;
    let cursor = match &q.despues_de {
        None => None,
        Some(raw) => Some(parse_cursor(raw).ok_or_else(|| {
            ApiError::invalid(
                "cursor_invalido",
                "despues_de",
                "cursor must be <snapshot_seq>:<dispersion_id>:<fecha_efectiva|->:<seq>",
            )
        })?),
    };
    let s = snapshot(&app, &company, &id, cursor.as_ref().map(|c| c.hwm)).await?;
    // Position: skip chain members before the cursor's dispersion.
    let mut start = 0;
    if let Some(c) = &cursor {
        start = s
            .chain
            .iter()
            .position(|seg| seg.id == c.dispersion_id)
            .ok_or_else(|| {
                ApiError::invalid(
                    "cursor_invalido",
                    "despues_de",
                    "dispersion not in this report",
                )
            })?;
    }
    let headers = header_map(&[
        ("x-monto-total", format_importe(s.monto)),
        ("x-transacciones", s.transacciones.to_string()),
        ("x-estado", s.estado.clone()),
        ("x-snapshot-seq", s.hwm.to_string()),
        (
            "content-disposition",
            format!("attachment; filename=\"{id}.csv\""),
        ),
    ]);
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    tokio::spawn(async move {
        let header_row = Bytes::from_static(
            b"transaction_id,tipo,monto,fecha_creacion,fecha_disponibilidad,dispersion_id,seq\n",
        );
        if tx.send(Ok(header_row)).await.is_err() {
            return;
        }
        for (i, seg) in s.chain[start..].iter().enumerate() {
            let at = if i == 0 { cursor.as_ref() } else { None };
            // B part (skipped when resuming inside A), then A part.
            let (mut b_pos, mut a_pos) = ((no_prev(), 0i64), seg.a_from);
            let mut do_b = true;
            if let Some(c) = at {
                match c.fe {
                    Some(fe) => b_pos = (fe, c.seq),
                    None => {
                        do_b = false;
                        a_pos = a_pos.max(c.seq);
                    }
                }
            }
            if let Err(e) = stream_seg(&app, &company, seg, &s.lsn, do_b, b_pos, a_pos, &tx).await {
                tracing::warn!(error = %e, "report stream aborted");
                let _ = tx.send(Err(std::io::Error::other(e.to_string()))).await;
                return;
            }
        }
    });
    Ok((
        StatusCode::OK,
        headers,
        [(header::CONTENT_TYPE, "text/csv; charset=utf-8")],
        stream_body(rx),
    )
        .into_response())
}

type Line = (Uuid, String, i64, DateTime<Utc>, NaiveDate, i64, NaiveDate);

#[allow(clippy::too_many_arguments)]
async fn stream_seg(
    app: &App,
    company: &str,
    seg: &Seg,
    lsn: &str,
    do_b: bool,
    mut b_pos: (NaiveDate, i64),
    mut a_pos: i64,
    tx: &tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>,
) -> anyhow::Result<()> {
    for part_b in [true, false] {
        if part_b && !do_b {
            continue;
        }
        loop {
            let (company, seg2) = (company.to_owned(), seg.clone());
            let rows: Vec<Line> = app
                .db
                .read_at(lsn, |mut c| {
                    let (company, s) = (company.clone(), seg2.clone());
                    async move {
                        let rows = if part_b {
                            sqlx::query(B_PAGE_SQL)
                                .bind(&company)
                                .bind(s.b_from)
                                .bind(s.b_to)
                                .bind(s.b_seq)
                                .bind(b_pos.0)
                                .bind(b_pos.1)
                                .fetch_all(&mut *c)
                                .await?
                        } else {
                            sqlx::query(A_PAGE_SQL)
                                .bind(&company)
                                .bind(a_pos)
                                .bind(s.a_to)
                                .bind(s.a_fe)
                                .fetch_all(&mut *c)
                                .await?
                        };
                        Ok(rows
                            .iter()
                            .map(|r| {
                                (
                                    r.get(0),
                                    r.get(1),
                                    r.get(2),
                                    r.get(3),
                                    r.get(4),
                                    r.get(5),
                                    r.get(6),
                                )
                            })
                            .collect())
                    }
                })
                .await?;
            let mut out = String::with_capacity(rows.len() * 128);
            for (id, tipo, monto, fc, fd, seq, _) in &rows {
                let sign = Tipo::parse(tipo).map_or(1, Tipo::sign);
                out.push_str(&format!(
                    "{id},{tipo},{},{},{fd},{},{seq}\n",
                    format_importe(sign * monto),
                    fmt_ts(*fc),
                    seg.id
                ));
            }
            // Each part advances only its own keyset position (a B row's seq is below A's lower bound).
            if let Some(last) = rows.last() {
                if part_b {
                    b_pos = (last.6, last.5);
                } else {
                    a_pos = last.5;
                }
            }
            if !out.is_empty() && tx.send(Ok(Bytes::from(out))).await.is_err() {
                return Ok(()); // client went away
            }
            if (rows.len() as i64) < PAGE {
                break;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor() {
        let c = parse_cursor("42:dsp_20261202_cmp_123:2026-12-02:17").unwrap();
        assert_eq!((c.hwm, c.fe, c.seq), (42, parse_date("2026-12-02"), 17));
        assert!(
            parse_cursor("42:dsp_20261202_cmp_123:-:17")
                .unwrap()
                .fe
                .is_none()
        );
        for bad in [
            "",
            "x:dsp_20261202_cmp_1:-:1",
            "1:nope:-:1",
            "1:dsp_20261202_cmp_1:2026-13-01:1",
            "1:dsp_20261202_cmp_1:-:0",
        ] {
            assert!(parse_cursor(bad).is_none(), "{bad}");
        }
    }
}
