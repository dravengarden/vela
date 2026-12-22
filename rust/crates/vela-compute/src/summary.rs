//! Rows that stand for many records, for answers from views.
//!
//! The records of a row agree in all fields that a view keeps. Of a measured
//! field they agree in the kind of its value, and a [`Summary`] has the rest.
//! So one row goes through the same bindings, predicate and populations as each
//! of its records would, and changes the state of a plan as all of them do.
use crate::{Instruction, Op, PhysicalPlan, Scalar, Type};

/// The values of a measured field in the records of one row.
#[derive(Debug, Clone, Copy)]
pub struct Summary<'a> {
    /// Of integers. The sum of doubles depends on their order.
    pub sum: Option<i128>,
    pub min: &'a Scalar,
    pub max: &'a Scalar,
    /// How many values are above each bound and not above the next.
    pub counts: &'a [u64],
    pub bounds: &'a [f64],
}

impl PhysicalPlan {
    /// The slot of a reduction that only looks at the value of one.
    pub(crate) fn plain(&self, reduction: usize) -> Option<usize> {
        match self.reductions[reduction].as_ref()?.code.as_slice() {
            [Instruction::Load(slot)] => Some(usize::from(*slot)),
            _ => None,
        }
    }

    /// Whether summaries with these bounds can replace the values of a slot.
    #[must_use]
    pub fn summarizes(&self, slot: usize, bounds: &[f64]) -> bool {
        let Some(binding) = self.logical.plan.fields.values().nth(slot) else {
            return false;
        };
        let Some(bit) = 1_u64.checked_shl(slot as u32) else {
            return false;
        };
        let uses = |program: &crate::Program| program.dependencies & bit != 0;
        matches!(binding.ty, Type::Int | Type::Double)
            && self.track.is_none()
            && !self.predicate.as_ref().is_some_and(uses)
            && !self.populations.iter().any(uses)
            && !self.keys.iter().any(|&key| usize::from(key) == slot)
            && self
                .logical
                .plan
                .reduce
                .values()
                .enumerate()
                .all(|(i, reducer)| {
                    !self.reductions[i].as_ref().is_some_and(uses)
                        || self.plain(i) == Some(slot)
                            && match reducer.op {
                                Op::Min | Op::Max => true,
                                Op::Sum => binding.ty == Type::Int,
                                Op::Histogram => reducer.bounds.iter().all(|b| bounds.contains(b)),
                                _ => false,
                            }
                })
    }
}
