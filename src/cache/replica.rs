//! Keeping the view of a replicated dataset applied to the head of what commits its
//! changes.

mod follow;
mod keep_current;
mod round;
mod step;
#[cfg(test)]
mod testing;

pub(crate) use keep_current::spawn;
