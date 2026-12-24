//! An owned SQLite value whose text may be any bytes. `rusqlite::types::Value` panics on text that is not UTF-8.

use rusqlite::Result;
use rusqlite::types::{ToSql, ToSqlOutput, ValueRef};

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum RawValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(Vec<u8>),
    Blob(Vec<u8>),
}

impl RawValue {
    pub(crate) fn as_ref(&self) -> ValueRef<'_> {
        match self {
            RawValue::Null => ValueRef::Null,
            RawValue::Integer(n) => ValueRef::Integer(*n),
            RawValue::Real(f) => ValueRef::Real(*f),
            RawValue::Text(t) => ValueRef::Text(t),
            RawValue::Blob(b) => ValueRef::Blob(b),
        }
    }
}

impl From<ValueRef<'_>> for RawValue {
    fn from(value: ValueRef<'_>) -> Self {
        match value {
            ValueRef::Null => RawValue::Null,
            ValueRef::Integer(n) => RawValue::Integer(n),
            ValueRef::Real(f) => RawValue::Real(f),
            ValueRef::Text(t) => RawValue::Text(t.to_vec()),
            ValueRef::Blob(b) => RawValue::Blob(b.to_vec()),
        }
    }
}

impl ToSql for RawValue {
    fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::Borrowed(self.as_ref()))
    }
}
