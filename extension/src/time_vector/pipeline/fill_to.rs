use pgrx::*;

use flat_serialize_macro::FlatSerializable;

use serde::{Deserialize, Serialize};

use super::*;

// TODO: there are one or two other gapfill objects in this extension, these should be unified
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq, Debug, FlatSerializable)]
#[repr(u64)]
pub enum FillToMethod {
    Locf,
    Interpolate,
    Nearest,
}

impl FillToMethod {
    pub fn fill_point(&self, lhs: &TSPoint, rhs: &TSPoint, target_ts: i64) -> TSPoint {
        match *self {
            FillToMethod::Locf => TSPoint {
                ts: target_ts,
                val: lhs.val,
            },
            FillToMethod::Interpolate => {
                let interval = rhs.ts as f64 - lhs.ts as f64;
                let left_wt = 1. - (target_ts - lhs.ts) as f64 / interval;
                let right_wt = 1. - (rhs.ts - target_ts) as f64 / interval;
                TSPoint {
                    ts: target_ts,
                    val: lhs.val * left_wt + rhs.val * right_wt,
                }
            }
            FillToMethod::Nearest => {
                if rhs.ts - target_ts >= target_ts - lhs.ts {
                    TSPoint {
                        ts: target_ts,
                        val: lhs.val,
                    }
                } else {
                    TSPoint {
                        ts: target_ts,
                        val: rhs.val,
                    }
                }
            }
        }
    }
}

// TODO is (immutable, parallel_safe) correct?
#[pg_extern(
    immutable,
    parallel_safe,
    name = "fill_to",
    schema = "toolkit_experimental"
)]
pub fn fillto_pipeline_element(
    interval: crate::raw::Interval,
    fill_method: String,
) -> toolkit_experimental::UnstableTimevectorPipeline<'static> {
    unsafe {
        let interval = interval.0.cast_mut_ptr::<pg_sys::Interval>() as *const pg_sys::Interval;
        // TODO: store the postgres interval object and use postgres timestamp/interval functions
        let interval =
            ((*interval).month as i64 * 30 + (*interval).day as i64) * 24 * 60 * 60 * 1000000
                + (*interval).time;
        validate_interval(interval);

        let fill_method = match fill_method.to_lowercase().as_str() {
            "locf" => FillToMethod::Locf,
            "interpolate" => FillToMethod::Interpolate,
            "linear" => FillToMethod::Interpolate,
            "nearest" => FillToMethod::Nearest,
            _ => panic!("Invalid fill method"),
        };

        Element::FillTo {
            interval,
            fill_method,
        }
        .flatten()
    }
}

// With a zero or negative interval, fill_to never reaches the next point and
// fills until the backend runs out of memory.
fn validate_interval(interval: i64) {
    if interval <= 0 {
        pgrx::ereport!(
            ERROR,
            PgSqlErrorCode::ERRCODE_INVALID_PARAMETER_VALUE,
            "fill_to requires an interval > 0"
        );
    }
}

pub fn fill_to<'s>(
    series: Timevector_TSTZ_F64<'s>,
    element: &toolkit_experimental::Element,
) -> Timevector_TSTZ_F64<'s> {
    let (interval, method) = match element {
        Element::FillTo {
            interval,
            fill_method,
        } => (*interval, fill_method),
        _ => unreachable!(),
    };
    // A pipeline read from text input never went through fillto_pipeline_element.
    validate_interval(interval);

    if !series.is_sorted() {
        panic!("Timevector must be sorted prior to passing to fill_to")
    }

    if series.has_nulls() {
        // TODO: This should be supportable outside of FillMode::Interpolate
        panic!("Fill_to requires a timevector to not have NULL values")
    }

    let mut result = vec![];
    let mut it = series.iter().peekable();
    let mut current = it.next();

    while let (Some(lhs), Some(rhs)) = (current, it.peek()) {
        if rhs.ts - lhs.ts > interval {
            let mut target = lhs.ts + interval;
            while target < rhs.ts {
                result.push(method.fill_point(&lhs, rhs, target));
                target += interval;
            }
        }

        current = it.next();
    }

    if result.is_empty() {
        return series;
    }

    let mut result: Vec<TSPoint> = series.iter().chain(result.into_iter()).collect();
    result.sort_by_key(|p| p.ts);

    let nulls_len = result.len().div_ceil(8);
    build! {
        Timevector_TSTZ_F64 {
            num_points: result.len() as _,
            flags: series.flags,
            internal_padding: [0; 3],
            points: result.into(),
            null_val: std::vec::from_elem(0_u8, nulls_len).into(),
        }
    }
}

#[cfg(any(test, feature = "pg_test"))]
#[pg_schema]
mod tests {
    use pgrx::*;
    use pgrx_macros::pg_test;

    #[pg_test]
    fn test_pipeline_fill_to() {
        Spi::connect_mut(|client| {
            client.update("SET timezone TO 'UTC'", None, &[]).unwrap();
            // using the search path trick for this test b/c the operator is
            // difficult to spot otherwise.
            let sp = client
                .update(
                    "SELECT format(' %s, toolkit_experimental',current_setting('search_path'))",
                    None,
                    &[],
                )
                .unwrap()
                .first()
                .get_one::<String>()
                .unwrap()
                .unwrap();
            client
                .update(&format!("SET LOCAL search_path TO {sp}"), None, &[])
                .unwrap();

            client
                .update(
                    "CREATE TABLE series(time timestamptz, value double precision)",
                    None,
                    &[],
                )
                .unwrap();
            client
                .update(
                    "INSERT INTO series \
                    VALUES \
                    ('2020-01-01 UTC'::TIMESTAMPTZ, 10.0), \
                    ('2020-01-03 UTC'::TIMESTAMPTZ, 20.0), \
                    ('2020-01-04 UTC'::TIMESTAMPTZ, 90.0), \
                    ('2020-01-06 UTC'::TIMESTAMPTZ, 30),   \
                    ('2020-01-09 UTC'::TIMESTAMPTZ, 40.0)",
                    None,
                    &[],
                )
                .unwrap();

            let val = client.update(
                "SELECT (timevector(time, value) -> fill_to('24 hours', 'locf'))::TEXT FROM series",
                None,
                &[]
            )
                .unwrap().first()
                .get_one::<String>().unwrap();
            assert_eq!(
                val.unwrap(),
                "(version:1,num_points:9,flags:1,internal_padding:(0,0,0),points:[\
                (ts:\"2020-01-01 00:00:00+00\",val:10.0),\
                (ts:\"2020-01-02 00:00:00+00\",val:10.0),\
                (ts:\"2020-01-03 00:00:00+00\",val:20.0),\
                (ts:\"2020-01-04 00:00:00+00\",val:90.0),\
                (ts:\"2020-01-05 00:00:00+00\",val:90.0),\
                (ts:\"2020-01-06 00:00:00+00\",val:30.0),\
                (ts:\"2020-01-07 00:00:00+00\",val:30.0),\
                (ts:\"2020-01-08 00:00:00+00\",val:30.0),\
                (ts:\"2020-01-09 00:00:00+00\",val:40.0)\
            ],null_val:[0,0])"
            );

            let val = client.update(
                "SELECT (timevector(time, value) -> fill_to('24 hours', 'linear'))::TEXT FROM series",
                None,
                &[]
            )
                .unwrap().first()
                .get_one::<String>().unwrap();
            assert_eq!(
                val.unwrap(),
                "(version:1,num_points:9,flags:1,internal_padding:(0,0,0),points:[\
                (ts:\"2020-01-01 00:00:00+00\",val:10.0),\
                (ts:\"2020-01-02 00:00:00+00\",val:15.0),\
                (ts:\"2020-01-03 00:00:00+00\",val:20.0),\
                (ts:\"2020-01-04 00:00:00+00\",val:90.0),\
                (ts:\"2020-01-05 00:00:00+00\",val:60.0),\
                (ts:\"2020-01-06 00:00:00+00\",val:30.0),\
                (ts:\"2020-01-07 00:00:00+00\",val:33.33333333333334),\
                (ts:\"2020-01-08 00:00:00+00\",val:36.66666666666667),\
                (ts:\"2020-01-09 00:00:00+00\",val:40.0)\
            ],null_val:[0,0])"
            );

            let val = client.update(
                "SELECT (timevector(time, value) -> fill_to('24 hours', 'nearest'))::TEXT FROM series",
                None,
                &[]
            )
                .unwrap().first()
                .get_one::<String>().unwrap();
            assert_eq!(
                val.unwrap(),
                "(version:1,num_points:9,flags:1,internal_padding:(0,0,0),points:[\
                (ts:\"2020-01-01 00:00:00+00\",val:10.0),\
                (ts:\"2020-01-02 00:00:00+00\",val:10.0),\
                (ts:\"2020-01-03 00:00:00+00\",val:20.0),\
                (ts:\"2020-01-04 00:00:00+00\",val:90.0),\
                (ts:\"2020-01-05 00:00:00+00\",val:90.0),\
                (ts:\"2020-01-06 00:00:00+00\",val:30.0),\
                (ts:\"2020-01-07 00:00:00+00\",val:30.0),\
                (ts:\"2020-01-08 00:00:00+00\",val:40.0),\
                (ts:\"2020-01-09 00:00:00+00\",val:40.0)\
            ],null_val:[0,0])"
            );

            let val = client.update(
                "SELECT (timevector(time, value) -> fill_to('10 hours', 'nearest'))::TEXT FROM series",
                None,
                &[]
            )
                .unwrap().first()
                .get_one::<String>().unwrap();
            assert_eq!(
                val.unwrap(),
                "(version:1,num_points:22,flags:1,internal_padding:(0,0,0),points:[\
                (ts:\"2020-01-01 00:00:00+00\",val:10.0),\
                (ts:\"2020-01-01 10:00:00+00\",val:10.0),\
                (ts:\"2020-01-01 20:00:00+00\",val:10.0),\
                (ts:\"2020-01-02 06:00:00+00\",val:20.0),\
                (ts:\"2020-01-02 16:00:00+00\",val:20.0),\
                (ts:\"2020-01-03 00:00:00+00\",val:20.0),\
                (ts:\"2020-01-03 10:00:00+00\",val:20.0),\
                (ts:\"2020-01-03 20:00:00+00\",val:90.0),\
                (ts:\"2020-01-04 00:00:00+00\",val:90.0),\
                (ts:\"2020-01-04 10:00:00+00\",val:90.0),\
                (ts:\"2020-01-04 20:00:00+00\",val:90.0),\
                (ts:\"2020-01-05 06:00:00+00\",val:30.0),\
                (ts:\"2020-01-05 16:00:00+00\",val:30.0),\
                (ts:\"2020-01-06 00:00:00+00\",val:30.0),\
                (ts:\"2020-01-06 10:00:00+00\",val:30.0),\
                (ts:\"2020-01-06 20:00:00+00\",val:30.0),\
                (ts:\"2020-01-07 06:00:00+00\",val:30.0),\
                (ts:\"2020-01-07 16:00:00+00\",val:40.0),\
                (ts:\"2020-01-08 02:00:00+00\",val:40.0),\
                (ts:\"2020-01-08 12:00:00+00\",val:40.0),\
                (ts:\"2020-01-08 22:00:00+00\",val:40.0),\
                (ts:\"2020-01-09 00:00:00+00\",val:40.0)\
            ],null_val:[0,0,0])"
            );
        });
    }

    // used to fill until the backend ran out of memory (#1004)
    #[pg_test(error = "fill_to requires an interval > 0")]
    fn test_fill_to_zero_interval() {
        Spi::run("SELECT toolkit_experimental.fill_to('0 seconds', 'locf')").unwrap();
    }

    #[pg_test(error = "fill_to requires an interval > 0")]
    fn test_fill_to_negative_interval() {
        Spi::run("SELECT toolkit_experimental.fill_to('-1 hour', 'locf')").unwrap();
    }

    // text input builds the element without fillto_pipeline_element
    #[pg_test(error = "fill_to requires an interval > 0")]
    fn test_fill_to_zero_interval_from_text() {
        Spi::run(
            "SELECT timevector('2020-01-01 UTC'::TIMESTAMPTZ, 1.0) \
            -> '(version:1,num_elements:1,elements:[FillTo(interval:0,fill_method:Locf)])'\
            ::toolkit_experimental.UnstableTimevectorPipeline",
        )
        .unwrap();
    }
}
