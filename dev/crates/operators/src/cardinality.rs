use anyhow::{bail, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cardinality {
    ManyToOne,
    OneToOne,
    ManyToMany,
}

impl Cardinality {
    pub fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "many_to_one" => Ok(Self::ManyToOne),
            "one_to_one" => Ok(Self::OneToOne),
            "many_to_many" => Ok(Self::ManyToMany),
            other => bail!("invalid join cardinality '{other}'"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViolationPolicy {
    FailJob,
    TakeFirst,
}

impl ViolationPolicy {
    pub fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "fail_job" => Ok(Self::FailJob),
            "take_first" => Ok(Self::TakeFirst),
            other => bail!("invalid on_violation policy '{other}' (expected fail_job or take_first)"),
        }
    }
}
