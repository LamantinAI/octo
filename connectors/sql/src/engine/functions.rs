//! SQLite functions supported under the connector's operation policy.

use sqlparser::ast::{Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, Value};

/// SQLite implements RAISE as a trigger expression, not a callable library function.
/// Only allow the statement-aborting form with a literal message.
pub(super) fn is_trigger_abort(function: &Function) -> bool {
    let FunctionArguments::List(args) = &function.args else {
        return false;
    };
    let [
        FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(mode))),
        FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(message))),
    ] = args.args.as_slice()
    else {
        return false;
    };
    args.duplicate_treatment.is_none()
        && args.clauses.is_empty()
        && mode.quote_style.is_none()
        && mode.value.eq_ignore_ascii_case("abort")
        && matches!(message.value, Value::SingleQuotedString(_))
}

pub(super) fn allowed_function(name: &str) -> bool {
    matches!(
        name,
        "abs"
            | "avg"
            | "count"
            | "sum"
            | "total"
            | "min"
            | "max"
            | "round"
            | "coalesce"
            | "ifnull"
            | "nullif"
            | "iif"
            | "length"
            | "octet_length"
            | "lower"
            | "upper"
            | "trim"
            | "ltrim"
            | "rtrim"
            | "substr"
            | "substring"
            | "replace"
            | "instr"
            | "typeof"
            | "unicode"
            | "char"
            | "hex"
            | "unhex"
            | "quote"
            | "concat"
            | "concat_ws"
            | "like"
            | "glob"
            | "date"
            | "time"
            | "datetime"
            | "julianday"
            | "unixepoch"
            | "strftime"
            | "timediff"
            | "current_date"
            | "current_time"
            | "current_timestamp"
            | "json"
            | "json_array"
            | "json_object"
            | "json_extract"
            | "json_type"
            | "json_valid"
            | "json_quote"
            | "json_array_length"
            | "json_group_array"
            | "json_group_object"
            | "row_number"
            | "rank"
            | "dense_rank"
            | "lag"
            | "lead"
            | "first_value"
            | "last_value"
    )
}
