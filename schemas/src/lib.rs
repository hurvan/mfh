#![allow(clippy::all, non_camel_case_types, dead_code)]

pub mod ev44 {
    include!(concat!(env!("OUT_DIR"), "/ev44_generated.rs"));
}
pub mod da00 {
    include!(concat!(env!("OUT_DIR"), "/da00_generated.rs"));
}
