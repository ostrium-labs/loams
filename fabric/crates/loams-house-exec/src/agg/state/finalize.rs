//! `finalizeAggregation(state)` (`FunctionFinalizeAggregation`): each row's
//! state, read with its function's codec, finalised as the function would
//! answer over the rows it saw.

use datafusion::arrow::array::{Array, ArrayRef, AsArray, new_empty_array};
use datafusion::common::ScalarValue;
use loams_house_sql::Registry;
use loams_house_types::{ChError, ChType};

use super::{columns, of_spec, read_state};
use crate::func::typed::{ChFn, Nulls, kernel, typer};

fn not_a_state(t: &ChType) -> ChError {
    ChError::illegal_type_of_argument(format!(
        "Argument for function finalizeAggregation must be state of aggregate function. Got {t} \
         instead"
    ))
}

fn df(e: datafusion::error::DataFusionError) -> ChError {
    ChError::logical_error(e.to_string())
}

/// Registers `finalizeAggregation`.
pub fn register(r: &mut Registry) {
    ChFn::new(
        "finalizeAggregation",
        Nulls::Own,
        typer(|s| {
            let [t] = s.types else {
                return Err(ChError::number_of_arguments_doesnt_match(format!(
                    "Number of arguments for function finalizeAggregation doesn't match: passed \
                     {}, should be 1",
                    s.types.len()
                )));
            };
            let ChType::AggregateFunction(spec) = t else {
                return Err(not_a_state(t));
            };
            Ok(of_spec(spec)?.0.result().clone())
        }),
        kernel(|c| {
            let ChType::AggregateFunction(spec) = &c.types[0] else {
                return Err(not_a_state(&c.types[0]));
            };
            let (agg, codec) = of_spec(spec)?;
            let types = agg.state();
            let a = &c.args[0];
            let b = a.as_binary_opt::<i32>().ok_or_else(|| {
                ChError::logical_error(format!("A state laid out as {}", a.data_type()))
            })?;
            let mut out = Vec::with_capacity(c.rows);
            for i in 0..c.rows {
                let mut acc = agg.accumulator().map_err(df)?;
                if b.is_valid(i) {
                    let state = read_state(codec.as_ref(), b.value(i))?;
                    let cols = columns(&[state], &types).map_err(df)?;
                    acc.merge_batch(&cols).map_err(df)?;
                }
                out.push(acc.evaluate().map_err(df)?);
            }
            if out.is_empty() {
                let dt = super::super::arrow_type(c.ret).map_err(df)?;
                return Ok(new_empty_array(&dt));
            }
            let array: ArrayRef = ScalarValue::iter_to_array(out).map_err(df)?;
            Ok(array)
        }),
    )
    .plain()
    .register(r);
}
