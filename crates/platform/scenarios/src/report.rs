use std::fmt;
use std::path::{Path, PathBuf};

/// What a passing specification covered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Summary {
    pub scenarios: usize,
    pub invariants: usize,
}

/// Every problem one run found, in the order found. Displays as a readable test failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Report {
    path: PathBuf,
    problems: Vec<String>,
}

impl Report {
    pub(crate) fn new(path: &Path) -> Self {
        Self {
            path: path.to_path_buf(),
            problems: Vec::new(),
        }
    }

    pub(crate) fn unreadable(path: &Path, problem: String) -> Self {
        Self {
            path: path.to_path_buf(),
            problems: vec![problem],
        }
    }

    pub(crate) fn specification_problem(&mut self, problem: String) {
        self.problems.push(problem);
    }

    pub(crate) fn scenario_failed(&mut self, scenario: &str, problem: String) {
        self.problems
            .push(format!("scenario '{scenario}': {problem}"));
    }

    pub(crate) fn into_result(self, summary: Summary) -> Result<Summary, Report> {
        if self.problems.is_empty() {
            Ok(summary)
        } else {
            Err(self)
        }
    }

    pub fn problems(&self) -> &[String] {
        &self.problems
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "{} problem(s) in {}:",
            self.problems.len(),
            self.path.display()
        )?;
        for problem in &self.problems {
            writeln!(f, "  - {problem}")?;
        }
        Ok(())
    }
}

impl std::error::Error for Report {}
