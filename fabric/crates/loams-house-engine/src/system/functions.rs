//! `currentDatabase()`, `timezone()` and `serverTimezone()` (plan HE1 Task
//! 38): constants of the statement, registered for each statement with its
//! current database and its session's zone ([`for_statement`]).

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{Result, ScalarValue, plan_err};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use loams_house_sql::Registry;
use loams_house_types::arrow::CH_TYPE;

use crate::settings::SERVER_TIMEZONE;

/// A function answering one `String` for the statement. Its field is not
/// nullable and carries the ClickHouse type, so `timezone()` is `String`, as
/// on the oracle, not the `Nullable(String)` a plain UDF's field would read
/// as.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Constant {
    name: String,
    value: String,
    signature: Signature,
}

impl ScalarUDFImpl for Constant {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        if !args.arg_fields.is_empty() {
            return plan_err!("{} takes no arguments", self.name);
        }
        let metadata = HashMap::from([(CH_TYPE.to_string(), "String".to_string())]);
        Ok(Arc::new(
            Field::new(&self.name, DataType::Utf8, false).with_metadata(metadata),
        ))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(
            self.value.clone(),
        ))))
    }
}

fn constant(name: &str, value: &str) -> ScalarUDF {
    ScalarUDF::new_from_impl(Constant {
        name: name.to_string(),
        value: value.to_string(),
        signature: Signature::nullary(Volatility::Stable),
    })
}

fn set(r: &mut Registry, database: &str, timezone: &str) {
    r.scalars.insert(
        "currentDatabase".into(),
        Arc::new(constant("currentDatabase", database)),
    );
    r.scalars
        .insert("timezone".into(), Arc::new(constant("timezone", timezone)));
    r.scalars.insert(
        "serverTimezone".into(),
        Arc::new(constant("serverTimezone", SERVER_TIMEZONE)),
    );
}

/// Registers the functions at the dev server's defaults (`default`, the
/// server's zone), so `system.functions` lists them.
pub fn register(r: &mut Registry) {
    set(r, "default", SERVER_TIMEZONE);
}

/// `base` with the functions answering for a statement in `database` whose
/// session zone is `timezone`.
pub fn for_statement(base: &Registry, database: &str, timezone: &str) -> Registry {
    let mut r = base.clone();
    set(&mut r, database, timezone);
    r
}
