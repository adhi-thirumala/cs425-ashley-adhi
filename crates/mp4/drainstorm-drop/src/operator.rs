use crate::Record;

/// One stage's operator. `self` is the operator's state, kept for the drop's lifetime
/// (e.g. running counts for an aggregate); stateless operators use a unit-like struct.
pub trait Operator: Sized {
  /// Built once from the stage's `op_args`.
  fn new(args: &[String]) -> anyhow::Result<Self>;

  /// Zero or more outputs per input: return `Option` for a filter, `[r]`/`Some(r)` for a
  /// transform, `Vec` for a fan-out.
  fn process(&mut self, input: Record) -> impl IntoIterator<Item = Record>;
}

