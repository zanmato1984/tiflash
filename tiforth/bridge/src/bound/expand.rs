//! The Expand of a fragment, as TiFlash's planner states its levels.
use super::{
    Failure,
    columns::{ColumnSource, Placed, slot},
    slice,
};
use arrow_array::{UInt64Array, new_null_array};
use arrow_schema::{FieldRef, Schema};
use std::sync::Arc;
use tiforth_operator::expand::{self, Expand};
use tiforth_types::HostColumns;

/// `BoundFlashLevelColumn`: what a level has in a column of its page.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct LevelColumn {
    kind: u32,
    value: u64,
}

impl LevelColumn {
    /// The input column `value`.
    const INPUT: u32 = 0;
    /// A NULL of that column's type.
    const NULL: u32 = 1;
    /// The number `value`.
    const NUMBER: u32 = 2;

    /// The input column whose value or NULL it is, unless it is a number.
    fn slot(self) -> Option<usize> {
        (self.kind != Self::NUMBER).then_some(self.value as usize)
    }

    fn bind(self, page: &[FieldRef]) -> Result<expand::LevelColumn, Failure> {
        let input = self.value as usize;
        Ok(match self.kind {
            Self::INPUT => expand::LevelColumn::Input(input),
            Self::NULL => {
                let field = slot(page, input)?;
                expand::LevelColumn::Constant(new_null_array(field.data_type(), 1))
            }
            Self::NUMBER => {
                expand::LevelColumn::Constant(Arc::new(UInt64Array::from(vec![self.value])))
            }
            _ => return Err(Failure::protocol("unknown column of a TiFlash level")),
        })
    }
}

/// `BoundFlashLevels`: the levels of an Expand. Another member has none.
#[repr(C)]
pub struct NativeLevels {
    count: usize,
    /// `width` columns for each level.
    columns: *const LevelColumn,
    width: usize,
    /// For each level, whether it makes each of the host's `sources` NULL.
    absent: *const u8,
    sources: usize,
}

impl NativeLevels {
    pub(super) unsafe fn get(&self) -> Result<Option<Levels<'_>>, Failure> {
        let count = self.count;
        Ok(if count == 0 {
            None
        } else {
            Some(Levels {
                count,
                columns: unsafe { slice(self.columns, count * self.width) }?,
                absent: unsafe { slice(self.absent, count * self.sources) }?,
            })
        })
    }
}

/// The levels of an Expand, one after the other in each list.
#[derive(Clone, Copy)]
pub(super) struct Levels<'a> {
    count: usize,
    columns: &'a [LevelColumn],
    absent: &'a [u8],
}

impl<'a> Levels<'a> {
    fn of<T>(&self, list: &'a [T]) -> impl Iterator<Item = &'a [T]> + use<'a, T> {
        let width = list.len() / self.count;
        (0..self.count).map(move |level| &list[level * width..][..width])
    }

    /// The columns of the pages handed on for pages of the columns `page`. A
    /// column has the same input column on every level, or a number on each.
    pub(super) fn place<'b>(&self, page: &[Placed<'b>]) -> Result<Vec<Placed<'b>>, Failure> {
        let first = self.of(self.columns).next().unwrap_or_default();
        let mut placed = first
            .iter()
            .map(|column| match column.slot() {
                Some(input) => slot(page, input),
                None => Ok(ColumnSource::Added { nullable: false }.into()),
            })
            .collect::<Result<Vec<Placed<'_>>, _>>()?;
        for level in self.of(self.columns) {
            for ((placed, first), column) in placed.iter_mut().zip(first).zip(level) {
                if column.slot() != first.slot() {
                    return Err(Failure::protocol(
                        "a column of a TiFlash Expand has two input columns",
                    ));
                }
                placed.nulled |= column.kind == LevelColumn::NULL;
            }
        }
        Ok(placed)
    }

    /// The Expand over pages of the fields `page`, in a fragment whose host
    /// keeps the columns of `sources`.
    pub(super) fn pipe(
        &self,
        page: Vec<FieldRef>,
        sources: &[Arc<dyn HostColumns>],
        lanes: usize,
    ) -> Result<Expand, Failure> {
        if self.absent.len() != self.count * sources.len() {
            return Err(Failure::protocol("TiFlash levels of other host columns"));
        }
        let names: Vec<_> = (0..self.columns.len() / self.count)
            .map(|column| column.to_string())
            .collect();
        let levels = self
            .of(self.columns)
            .map(|level| level.iter().map(|column| column.bind(&page)).collect())
            .collect::<Result<Vec<_>, _>>()?;
        let absent = self
            .of(self.absent)
            .map(|absent| {
                (0..absent.len())
                    .filter(|&source| absent[source] != 0)
                    .collect()
            })
            .collect();
        Expand::new(&Arc::new(Schema::new(page)), &names, levels, lanes)
            .and_then(|expand| expand.with_host_columns(sources, absent))
            .map_err(|error| Failure::transport_text(error.to_string()))
    }
}

#[cfg(test)]
impl LevelColumn {
    pub(super) fn input(slot: u64) -> Self {
        Self {
            kind: Self::INPUT,
            value: slot,
        }
    }

    pub(super) fn null(slot: u64) -> Self {
        Self {
            kind: Self::NULL,
            value: slot,
        }
    }

    pub(super) fn number(value: u64) -> Self {
        Self {
            kind: Self::NUMBER,
            value,
        }
    }
}

#[cfg(test)]
impl NativeLevels {
    /// `count` levels of `columns`, for a host that keeps no column.
    pub(super) fn new(count: usize, columns: &[LevelColumn]) -> Self {
        Self {
            count,
            columns: columns.as_ptr(),
            width: columns.len() / count,
            absent: std::ptr::null(),
            sources: 0,
        }
    }

    /// The levels for a host with sources, of which `absent` says for each
    /// level which are NULL.
    pub(super) fn with_absent(self, absent: &[u8]) -> Self {
        Self {
            absent: absent.as_ptr(),
            sources: absent.len() / self.count,
            ..self
        }
    }
}
