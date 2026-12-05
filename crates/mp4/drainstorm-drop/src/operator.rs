use crate::Record;

/// One stage's operator. `self` is the operator's state, kept for the drop's lifetime
/// (e.g. running counts for an aggregate); stateless operators use a unit-like struct.
pub trait Operator: Sized {
  /// Built once from the stage's `op_args`.
  fn new(args: &[String]) -> anyhow::Result<Self>;

  /// Outputs reuse the input's tuple id instead of appending their output index. Only for
  /// operators emitting at most one record per input (the source), else ids would collide.
  const KEEP_INPUT_ID: bool = false;

  /// Zero or more outputs per input: return `Option` for a filter, `[r]`/`Some(r)` for a
  /// transform, `Vec` for a fan-out.
  fn process(&mut self, input: Record) -> impl IntoIterator<Item = Record>;
}

