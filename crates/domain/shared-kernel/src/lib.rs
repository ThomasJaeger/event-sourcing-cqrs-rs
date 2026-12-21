//! The shared kernel: value objects more than one bounded context depends on, so changing one is
//! a decision both contexts make together. Pattern from Chapter 7.

mod address;
mod input;
mod money;

pub use address::Address;
pub use input::{
    InputError, MAXIMUM_AMOUNT, is_blank, require_address, require_amount, require_id,
    require_supported_text, require_text,
};
pub use money::{Currency, Money, MoneyError};
pub use rust_decimal::Decimal;
