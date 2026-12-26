//! A TopN or a Sort of a fragment, as TiFlash describes it.
//!
//! Its keys are columns of the page below. A Projection of its own computes the
//! other keys ahead of it.
use super::{
    Failure,
    columns::HostField,
    native_type::FieldType,
    plan::{self, Plan},
};
use arrow_schema::{FieldRef, Schema, SchemaRef};
use broken_pipeline::SharedSinkOp;
use std::num::NonZeroUsize;
use tiforth_memory::HostMemory;
use tiforth_operator::{
    TiForthTypes,
    ordering::{
        NullPlacement, OrderPlan, OrderScope, OrderingError, SortDirection, SortKey, SortKeyType,
        sort::Sort,
        topn::{TopN, TopNCount},
    },
};
use tiforth_types::{SqlKind, SqlType};

/// `BoundFlashOrderKey`: a column of the page to order by.
#[repr(C)]
pub struct Key {
    declared: FieldType,
    /// The Projection that computes the column and which of its results it is.
    /// Null for a column of the host.
    plan: *const Plan,
    result: usize,
    descending: bool,
}

/// `BoundFlashOrder`: the operator that hands on the rows of its input in the
/// order of their keys.
pub struct Order {
    keys: Box<[OrderKey]>,
    /// How a page of the host has each key.
    fields: Box<[HostField]>,
    /// The rows a TopN hands on. A Sort hands on all rows.
    limit: Option<usize>,
    /// Each lane orders its own rows. Otherwise the rows of all lanes come in
    /// one order, on one lane.
    pub(super) per_lane: bool,
    page_rows: NonZeroUsize,
}

struct OrderKey {
    ty: SqlType,
    descending: bool,
}

#[cfg(test)]
impl Key {
    pub(super) fn host(declared: FieldType, descending: bool) -> Self {
        Self {
            declared,
            plan: std::ptr::null(),
            result: 0,
            descending,
        }
    }

    pub(super) fn computed(
        declared: FieldType,
        plan: &Plan,
        result: usize,
        descending: bool,
    ) -> Self {
        Self {
            declared,
            plan,
            result,
            descending,
        }
    }
}

impl Key {
    /// The key, how a page of the host has it, and the column it reads.
    unsafe fn bind(&self) -> Result<(OrderKey, HostField, FieldRef), Failure> {
        let declared = plan::column(self.declared)?;
        let host = HostField::new("key", declared.sql_type, declared.nullable)?;
        let (ty, column) = match unsafe { self.plan.as_ref() } {
            None => (declared.sql_type, host.field.clone()),
            Some(plan) => {
                let (_, result) = plan.outputs.get(self.result).ok_or_else(|| {
                    Failure::protocol("a TiFlash order key names no result of its Projection")
                })?;
                let result = result.result_type().sql_type;
                // The key says how its strings compare.
                let ty = match (result.kind, declared.sql_type.kind) {
                    (SqlKind::Binary(_), SqlKind::Binary(_)) => declared.sql_type,
                    _ => result,
                };
                (ty, plan.result_schema()?.fields()[self.result].clone())
            }
        };
        let descending = self.descending;
        Ok((OrderKey { ty, descending }, host, column))
    }
}

/// Bind a TopN with a `limit`, or a Sort. TiForth declines keys that it has no
/// order for.
pub unsafe fn bind(
    keys: &[Key],
    limit: Option<u64>,
    per_lane: bool,
    page_rows: usize,
) -> Result<Order, Failure> {
    let mut order_keys = Vec::with_capacity(keys.len());
    let mut fields = Vec::with_capacity(keys.len());
    let mut columns = Vec::with_capacity(keys.len());
    for key in keys {
        let (key, field, column) = unsafe { key.bind() }?;
        order_keys.push(key);
        fields.push(field);
        columns.push(column);
    }
    let order = Order {
        keys: order_keys.into(),
        fields: fields.into(),
        limit: limit
            .map(usize::try_from)
            .transpose()
            .map_err(Failure::transport)?,
        per_lane,
        page_rows: NonZeroUsize::new(page_rows)
            .ok_or_else(|| Failure::protocol("a TiFlash page without rows"))?,
    };
    let slots: Vec<_> = (0..columns.len()).collect();
    let plan = order.plan(&slots, &[], ());
    Sort::plan_schema(&Schema::new(columns), &plan)
        .map_err(|error| Failure::decline(error.to_string()))?;
    Ok(order)
}

/// An [`Order`] in a fragment.
#[derive(Clone, Copy)]
pub(super) struct PlannedOrder<'a> {
    pub order: &'a Order,
    /// The page column of each key.
    pub keys: &'a [usize],
    /// The page columns it hands on.
    pub carried: &'a [usize],
}

impl PlannedOrder<'_> {
    /// The operator over pages of `input`, for `tasks` lanes that feed it
    /// together.
    pub(super) fn operator(
        &self,
        input: SchemaRef,
        tasks: NonZeroUsize,
    ) -> Result<Operator, OrderingError> {
        let Order {
            limit, page_rows, ..
        } = *self.order;
        let Some(limit) = limit else {
            let plan = self.order.plan(self.keys, self.carried, ());
            return Sort::bind(input, plan, page_rows, tasks).map(Operator::Sort);
        };
        let plan = self.order.plan(self.keys, self.carried, 0);
        let limit = TopNCount::Limited(limit);
        TopN::bind_plan(input, plan, limit, page_rows, tasks).map(Operator::TopN)
    }
}

impl Order {
    pub(super) fn host_fields(&self) -> &[HostField] {
        &self.fields
    }

    fn plan<Global>(&self, keys: &[usize], output: &[usize], scope: Global) -> OrderPlan<Global> {
        let order = keys.iter().zip(&self.keys).map(|(&slot, key)| {
            // NULL is the smallest value.
            let (direction, nulls) = if key.descending {
                (SortDirection::Descending, NullPlacement::Last)
            } else {
                (SortDirection::Ascending, NullPlacement::First)
            };
            SortKey {
                slot,
                value_type: SortKeyType::Sql(key.ty),
                direction,
                nulls,
            }
        });
        OrderPlan {
            order: order.collect(),
            output: output.into(),
            scope: OrderScope::Global(scope),
        }
    }
}

pub(super) enum Operator {
    TopN(TopN),
    Sort(Sort),
}

impl Operator {
    /// The sink of one more execution.
    pub(super) fn sink(
        &self,
        memory: HostMemory,
    ) -> Result<SharedSinkOp<TiForthTypes>, OrderingError> {
        match self {
            Self::TopN(topn) => Ok(topn.sink(memory)),
            Self::Sort(sort) => sort.sink(memory, None),
        }
    }
}
