//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! SQL text functions are catalog objects. Store the declaration, then
//! rebind the referenced routines once against the calling statement view.

mod format;
mod program;

use basisdb_mvcc::Value;
use sqlparser::ast::{
    CreateFunction, CreateFunctionBody, DataType, DropFunction, Expr, FunctionReturnType,
    OperateFunctionArg, Statement, Value as Literal, visit_expressions,
};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::sync::Arc;

use crate::error::unsupported;
use crate::rows::RowError;
use crate::session::{Output, Tag};
use crate::write::Plan;
use crate::{SqlError, bind};
pub(crate) use format::{format, quote, text};
pub(crate) use program::Program;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("function {0} already exists")]
    Exists(String),
    #[error("function {0} does not exist")]
    Missing(String),
    #[error("too few arguments for format()")]
    MissingFormatArgument,
    #[error("query string argument of EXECUTE is null")]
    NullCommand,
}

impl Error {
    pub(crate) fn sqlstate(&self) -> &'static str {
        match self {
            Self::Exists(_) => "42723",
            Self::Missing(_) => "42883",
            Self::MissingFormatArgument => "22023",
            Self::NullCommand => "22004",
        }
    }
}

type Definitions = BTreeMap<String, Arc<Program>>;

tokio::task_local! {
    pub(crate) static DEFINITIONS: Definitions;
}

pub(crate) fn lookup(name: &str, arity: usize) -> Result<Option<Arc<Program>>, SqlError> {
    let Some(program) = DEFINITIONS.try_with(|defs| defs.get(name).cloned()).ok().flatten() else {
        return Ok(None);
    };
    if program.arity != arity {
        return Err(Error::Missing(name.to_owned()).into());
    }
    Ok(Some(program))
}

const ROUTINES: &[u8] = b"sql/f/";

fn key(name: &str) -> Vec<u8> {
    [ROUTINES, name.as_bytes()].concat()
}

pub(crate) fn load(plan: &mut Plan<'_>, statement: &Statement) -> Result<Definitions, RowError> {
    let mut names = BTreeSet::new();
    let _: ControlFlow<()> = visit_expressions(statement, |expr| {
        if let Expr::Function(call) = expr
            && let Ok(name) = bind::object_name(&call.name)
        {
            names.insert(name);
        }
        ControlFlow::Continue(())
    });
    let mut definitions = Definitions::new();
    for name in names {
        let Some(record) = plan.get(key(&name))? else { continue };
        let (args, source) = decode(&record.record.value)?;
        let program = Program::compile(args, source)?;
        definitions.insert(name, Arc::new(program));
    }
    Ok(definitions)
}

fn decode(value: &Value) -> Result<(Vec<String>, &str), RowError> {
    let invalid = || RowError::Corrupt("invalid function descriptor".into());
    let Value::List(items) = value else { return Err(invalid()) };
    let [Value::Str(source), args @ ..] = items.as_slice() else { return Err(invalid()) };
    let names = args
        .iter()
        .map(|v| match v {
            Value::Str(s) => Ok(s.clone()),
            _ => Err(invalid()),
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok((names, source))
}

pub(crate) struct Definition {
    pub name: String,
    pub source: String,
    pub arguments: Vec<String>,
}

pub(crate) fn catalog(plan: &mut Plan<'_>) -> Result<Vec<Definition>, RowError> {
    let mut functions = Vec::new();
    for record in plan.scan(basisdb_mvcc::txn::prefix_range(ROUTINES.to_vec()))? {
        let name = std::str::from_utf8(&record.key[ROUTINES.len()..])
            .map_err(|_| RowError::Corrupt("invalid function name".into()))?;
        let (arguments, source) = decode(&record.record.value)?;
        functions.push(Definition { name: name.into(), source: source.into(), arguments });
    }
    Ok(functions)
}

pub(crate) fn ddl(plan: &mut Plan<'_>, statement: &Statement) -> Result<Option<Output>, RowError> {
    let tag = match statement {
        Statement::CreateFunction(definition) => {
            create(plan, definition)?;
            Tag::CreateFunction
        }
        Statement::DropFunction(drop) => {
            remove(plan, drop)?;
            Tag::DropFunction
        }
        _ => return Ok(None),
    };
    Ok(Some(Output::Done { tag }))
}

fn create(plan: &mut Plan<'_>, definition: &CreateFunction) -> Result<(), RowError> {
    let CreateFunction {
        name,
        args: Some(args),
        return_type: Some(FunctionReturnType::DataType(DataType::Text)),
        language: Some(language),
        function_body:
            Some(CreateFunctionBody::AsBeforeOptions { body: Expr::Value(body), link_symbol: None }),
        or_alter: false,
        or_replace: false,
        temporary: false,
        if_not_exists: false,
        behavior: None,
        called_on_null: None,
        parallel: None,
        security: None,
        set_params,
        using: None,
        determinism_specifier: None,
        options: None,
        remote_connection: None,
    } = definition
    else {
        return Err(unsupported("these CREATE FUNCTION options").into());
    };
    if bind::ident_name(language) != "plpgsql" || !set_params.is_empty() {
        return Err(unsupported("this function language or settings").into());
    }
    let source = match &body.value {
        Literal::DollarQuotedString(body) => &body.value,
        Literal::SingleQuotedString(body) => body,
        _ => return Err(unsupported("this function body").into()),
    };
    let name = bind::object_name(name)?;
    if name == "format" || args.len() > 100 {
        return Err(unsupported("overloading FORMAT or more than 100 function arguments").into());
    }
    let names = args
        .iter()
        .map(|arg| match arg {
            OperateFunctionArg {
                mode: None,
                name: Some(id),
                data_type: DataType::Text,
                default_expr: None,
            } => Ok(bind::ident_name(id)),
            _ => Err(unsupported("function parameters other than named text inputs")),
        })
        .collect::<Result<Vec<_>, _>>()?;
    Program::compile(names.clone(), source)?;
    let key = key(&name);
    if plan.get(key.clone())?.is_some() {
        return Err(SqlError::from(Error::Exists(name)).into());
    }
    let mut fields = vec![Value::Str(source.clone())];
    fields.extend(names.into_iter().map(Value::Str));
    plan.put(key, Value::List(fields), None);
    Ok(())
}

fn remove(plan: &mut Plan<'_>, drop: &DropFunction) -> Result<(), RowError> {
    let [signature] = drop.func_desc.as_slice() else {
        return Err(unsupported("dropping multiple functions").into());
    };
    if drop.drop_behavior.is_some() {
        return Err(unsupported("function drop options").into());
    }
    let name = bind::object_name(&signature.name)?;
    if let Some(record) = plan.get(key(&name))? {
        let (names, _) = decode(&record.record.value)?;
        if signature.args.as_ref().is_none_or(|args| {
            args.len() == names.len()
                && args.iter().all(|arg| {
                    arg.mode.is_none()
                        && arg.default_expr.is_none()
                        && arg.data_type == DataType::Text
                })
        }) {
            plan.delete(&record);
            return Ok(());
        }
    }
    if !drop.if_exists {
        return Err(SqlError::from(Error::Missing(name)).into());
    }
    Ok(())
}
