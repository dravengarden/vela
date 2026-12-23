//! What a query takes out of single attributes, such as
//! `attributes ->> 'key'`. The scan evaluates it on documents that have only
//! this one, once for each distinct value.

use super::columns::{Column, Output};
use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray, UInt32Array};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::common::tree_node::{Transformed, TransformedResult as _, TreeNode as _};
use datafusion::error::Result as DfResult;
use datafusion::physical_expr::expressions::{Column as Place, Literal};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use serde_json::Value;
use std::sync::Arc;
use vela_core::compact::SPAN;

type Expr = Arc<dyn PhysicalExpr>;

/// Functions whose result depends on nothing but what is at a path.
const FUNCTIONS: [&str; 11] = [
    "json_as_text",
    "json_contains",
    "json_get",
    "json_get_array",
    "json_get_bool",
    "json_get_float",
    "json_get_int",
    "json_get_json",
    "json_get_str",
    "json_length",
    "json_object_keys",
];

#[derive(Clone, Debug)]
pub(super) struct Json {
    pub(super) key: String,
    /// Of the only column of a batch of documents.
    call: Expr,
}

impl Json {
    /// `at` is the place of `attributes`.
    fn of(expr: &Expr, at: usize) -> Option<Self> {
        let call = expr.downcast_ref::<ScalarFunctionExpr>()?;
        if !FUNCTIONS.contains(&call.fun().name()) {
            return None;
        }
        let [attributes, path @ ..] = call.args() else {
            return None;
        };
        let text = |arg: &Expr| -> Option<String> {
            let value: &ScalarValue = arg.downcast_ref::<Literal>()?.value();
            value.try_as_str().flatten().map(str::to_owned)
        };
        let key = text(path.first()?)?;
        if attributes.downcast_ref::<Place>()?.index() != at
            || !path.iter().all(|arg| arg.is::<Literal>())
        {
            return None;
        }
        let mut args = call.args().to_vec();
        args[0] = Arc::new(Place::new(Column::Attributes.name(), 0));
        let call = Arc::clone(expr).with_new_children(args).ok()?;
        Some(Self { key, call })
    }

    /// The attributes that tell how scrubbing changes this one.
    pub(super) fn scrubbed_with(&self) -> impl Iterator<Item = &str> {
        // Scrubbing takes away the `value` of a pair whose name is secret.
        let pair: &[&str] = if self.key == "value" {
            &["key", "name"]
        } else {
            &[]
        };
        std::iter::once(self.key.as_str()).chain(pair.iter().copied())
    }

    /// Whether this attribute alone tells the result.
    pub(super) fn is_alone(&self) -> bool {
        self.key != SPAN && self.scrubbed_with().count() == 1
    }

    pub(super) fn document(&self, value: &Value) -> String {
        format!("{{{}:{value}}}", Value::from(self.key.as_str()))
    }
}

/// The documents of the rows of a batch.
#[derive(Default)]
pub(super) struct Documents {
    distinct: Vec<String>,
    /// For each row, one of them, or 0 for one without the attribute.
    rows: Vec<u32>,
}

impl Documents {
    /// Adds a row, and returns how many bytes it takes.
    pub(super) fn push(&mut self, document: Option<String>) -> usize {
        let Some(document) = document else {
            self.rows.push(0);
            return 0;
        };
        let size = document.len();
        let number = self.add(document);
        self.rows.push(number);
        size
    }

    /// Adds a document for [`Self::repeat`].
    pub(super) fn add(&mut self, document: String) -> u32 {
        self.distinct.push(document);
        self.distinct.len() as u32
    }

    pub(super) fn repeat(&mut self, number: u32) {
        self.rows.push(number);
    }

    pub(super) fn finish(&mut self, json: &Json) -> DfResult<ArrayRef> {
        let distinct = std::mem::take(&mut self.distinct);
        let documents = std::iter::once("{}").chain(distinct.iter().map(String::as_str));
        let documents: ArrayRef = Arc::new(StringArray::from_iter_values(documents));
        let field = Field::new(Column::Attributes.name(), DataType::Utf8, false);
        let schema = Arc::new(Schema::new(vec![field]));
        let batch = RecordBatch::try_new(schema, vec![documents])?;
        let results = json.call.evaluate(&batch)?.into_array(batch.num_rows())?;
        let rows = UInt32Array::from(std::mem::take(&mut self.rows));
        Ok(take(&results, &rows, None)?)
    }
}

/// A scan that evaluates what a projection takes out of single attributes, and
/// what is left of the projection. `None` if it needs all attributes.
pub(super) fn absorb(
    projection: &ProjectionExec,
    outputs: &[Output],
    schema: &SchemaRef,
) -> Option<(Vec<Output>, SchemaRef, Vec<ProjectionExpr>)> {
    let is_attributes = |output: &Output| output.column() == Some(Column::Attributes);
    let at = outputs.iter().position(is_attributes)?;
    let mut calls: Vec<Expr> = Vec::new();
    let mut new = Vec::new();
    let mut fields = Vec::new();
    let mut places = vec![None; outputs.len()];
    for (from, output) in outputs.iter().enumerate() {
        if from != at {
            places[from] = Some(new.len());
            new.push(output.clone());
            fields.push(schema.field(from).clone());
        }
    }
    let others = new.len();
    let mut rewrite = |expr: Expr| {
        if let Some(json) = Json::of(&expr, at) {
            let known = calls.iter().position(|call| call.as_ref() == expr.as_ref());
            let place = known.unwrap_or(calls.len());
            let name = format!("{expr}");
            if known.is_none() {
                let field = expr.return_field(schema)?;
                let field = field.as_ref().clone().with_name(&name);
                fields.push(field.with_nullable(expr.nullable(schema)?));
                new.push(Output::Json(json));
                calls.push(expr);
            }
            return Ok(Transformed::new(
                Arc::new(Place::new(&name, others + place)) as Expr,
                true,
                datafusion::common::tree_node::TreeNodeRecursion::Jump,
            ));
        }
        let Some(place) = expr.downcast_ref::<Place>() else {
            return Ok(Transformed::no(expr));
        };
        // All attributes: nothing is won.
        let to = places[place.index()].ok_or_else(|| {
            datafusion::error::DataFusionError::Internal("all attributes are needed".into())
        })?;
        Ok(Transformed::yes(
            Arc::new(Place::new(place.name(), to)) as Expr
        ))
    };
    let exprs = projection.expr().iter().map(|one| {
        let expr = Arc::clone(&one.expr).transform_down(&mut rewrite).data()?;
        Ok(ProjectionExpr::new(expr, one.alias.clone()))
    });
    let exprs = exprs.collect::<DfResult<Vec<_>>>().ok()?;
    if calls.is_empty() {
        return None;
    }
    Some((new, Arc::new(Schema::new(fields)), exprs))
}
