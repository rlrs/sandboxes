//! Node admission service (`AdmissionService`), transition ledger, fair slot pools,
//! growth forecasts, and pure admission decisions.

pub mod decide;
pub mod fair;
pub mod growth;
pub mod ledger;
pub mod port;
pub mod service;
pub mod sources;

#[cfg(test)]
mod tests;

/// `(sandbox_id, sandbox_generation)`.
pub type Owner = (String, u64);
