#![forbid(unsafe_code)]
//! SigmaOS Polars integration: DataFrame pipeline configuration and execution tracking.

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum PolarsError {
    #[error("pipeline not found: {0}")]
    PipelineNotFound(String),
    #[error("invalid operation: {0}")]
    InvalidOperation(String),
    #[error("schema mismatch: expected {expected}, got {got}")]
    SchemaMismatch { expected: String, got: String },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum ColumnType {
    Int64,
    Float64,
    Utf8,
    Boolean,
    Date,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnSchema {
    pub name: String,
    pub col_type: ColumnType,
    pub nullable: bool,
}

impl ColumnSchema {
    pub fn new(name: &str, col_type: ColumnType, nullable: bool) -> Self {
        Self {
            name: name.to_string(),
            col_type,
            nullable,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum PipelineOp {
    Filter(String),
    Select(Vec<String>),
    GroupBy(Vec<String>),
    Sort { column: String, ascending: bool },
    Limit(usize),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PolarsPipeline {
    pub name: String,
    pub source: String,
    pub schema: Vec<ColumnSchema>,
    pub operations: Vec<PipelineOp>,
}

impl PolarsPipeline {
    pub fn new(name: &str, source: &str) -> Self {
        Self {
            name: name.to_string(),
            source: source.to_string(),
            schema: Vec::new(),
            operations: Vec::new(),
        }
    }
    pub fn add_schema_column(&mut self, col: ColumnSchema) {
        self.schema.push(col);
    }
    pub fn add_operation(&mut self, op: PipelineOp) {
        self.operations.push(op);
    }
    pub fn validate(&self) -> Result<(), PolarsError> {
        if self.source.is_empty() {
            return Err(PolarsError::InvalidOperation(
                "source cannot be empty".into(),
            ));
        }
        Ok(())
    }
}

pub struct PolarsManager {
    pipelines: Vec<PolarsPipeline>,
}

impl PolarsManager {
    pub fn new() -> Self {
        Self {
            pipelines: Vec::new(),
        }
    }
    pub fn register_pipeline(&mut self, p: PolarsPipeline) -> Result<(), PolarsError> {
        p.validate()?;
        self.pipelines.push(p);
        Ok(())
    }
    pub fn get_pipeline(&self, name: &str) -> Result<&PolarsPipeline, PolarsError> {
        self.pipelines
            .iter()
            .find(|p| p.name == name)
            .ok_or_else(|| PolarsError::PipelineNotFound(name.to_string()))
    }
    pub fn list_pipelines(&self) -> &[PolarsPipeline] {
        &self.pipelines
    }
}

impl Default for PolarsManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn test_register_pipeline_aaa() {
        // Arrange
        let mut mgr = PolarsManager::new();
        let mut p = PolarsPipeline::new("sales-etl", "data/sales.parquet");
        p.add_schema_column(ColumnSchema::new("revenue", ColumnType::Float64, false));
        p.add_operation(PipelineOp::Filter("revenue > 0".to_string()));
        p.add_operation(PipelineOp::Sort {
            column: "revenue".to_string(),
            ascending: false,
        });
        // Act
        mgr.register_pipeline(p).unwrap();
        // Assert
        assert_eq!(mgr.list_pipelines().len(), 1);
        assert_eq!(mgr.list_pipelines()[0].operations.len(), 2);
    }
    #[test]
    fn test_pipeline_not_found_aaa() {
        // Arrange
        let mgr = PolarsManager::new();
        // Act
        let result = mgr.get_pipeline("missing");
        // Assert
        assert!(matches!(result, Err(PolarsError::PipelineNotFound(_))));
    }
    #[test]
    fn test_pipeline_operations_aaa() {
        // Arrange
        let mut p = PolarsPipeline::new("test", "data/test.csv");
        // Act
        p.add_operation(PipelineOp::Select(vec![
            "id".to_string(),
            "name".to_string(),
        ]));
        p.add_operation(PipelineOp::Limit(100));
        // Assert
        assert_eq!(p.operations.len(), 2);
        assert_eq!(p.operations[1], PipelineOp::Limit(100));
    }
    #[test]
    fn test_invalid_pipeline_source_aaa() {
        // Arrange
        let p = PolarsPipeline::new("empty-source", "");
        // Act
        let result = p.validate();
        // Assert
        assert!(matches!(result, Err(PolarsError::InvalidOperation(_))));
    }

    #[test]
    fn test_column_schema_fields_preserved_aaa() {
        // Arrange / Act
        let col = ColumnSchema::new("price", ColumnType::Float64, false);
        // Assert
        assert_eq!(col.name, "price");
        assert_eq!(col.col_type, ColumnType::Float64);
        assert!(!col.nullable);
    }

    #[test]
    fn test_pipeline_group_by_and_limit_ops_aaa() {
        // Arrange
        let mut p = PolarsPipeline::new("etl", "src.parquet");
        // Act
        p.add_operation(PipelineOp::GroupBy(vec!["region".into()]));
        p.add_operation(PipelineOp::Limit(50));
        // Assert
        assert_eq!(p.operations.len(), 2);
        assert_eq!(p.operations[1], PipelineOp::Limit(50));
    }

    #[test]
    fn test_register_multiple_pipelines_aaa() {
        // Arrange
        let mut mgr = PolarsManager::new();
        // Act
        mgr.register_pipeline(PolarsPipeline::new("p1", "a.csv"))
            .unwrap();
        mgr.register_pipeline(PolarsPipeline::new("p2", "b.csv"))
            .unwrap();
        // Assert
        assert_eq!(mgr.list_pipelines().len(), 2);
    }

    #[test]
    fn test_column_type_values_aaa() {
        // Arrange / Assert
        assert_eq!(ColumnType::Int64, ColumnType::Int64);
        assert_ne!(ColumnType::Int64, ColumnType::Utf8);
        assert_ne!(ColumnType::Boolean, ColumnType::Date);
    }

    #[test]
    fn test_pipeline_initial_state_empty_aaa() {
        // Arrange / Act
        let p = PolarsPipeline::new("my-pipe", "data/in.csv");
        // Assert
        assert_eq!(p.name, "my-pipe");
        assert_eq!(p.source, "data/in.csv");
        assert!(p.schema.is_empty());
        assert!(p.operations.is_empty());
    }
}
