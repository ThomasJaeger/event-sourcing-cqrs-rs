//! Checks of a specification's own completeness that workflow and read-model files share.

use std::collections::{BTreeMap, BTreeSet};

use crate::report::Report;

/// Every scenario has a name no other scenario uses, so a report points at one scenario.
pub(crate) fn check_scenario_names<'a>(
    names: impl IntoIterator<Item = &'a str>,
    report: &mut Report,
) {
    let mut seen = BTreeSet::new();
    for name in names {
        if !seen.insert(name) {
            report.specification_problem(format!("scenario name '{name}' is used twice"));
        }
    }
}

/// Every rule is declared once and demonstrated by a scenario, and every scenario names a
/// declared rule. `scenarios` yields each scenario's name and the rule it names.
pub(crate) fn check_rule_coverage<'a>(
    rules: impl IntoIterator<Item = &'a str>,
    scenarios: impl IntoIterator<Item = (&'a str, &'a str)>,
    report: &mut Report,
) {
    let mut demonstrated: BTreeMap<&str, usize> = BTreeMap::new();
    for rule in rules {
        if demonstrated.insert(rule, 0).is_some() {
            report.specification_problem(format!("rule '{rule}' is declared twice"));
        }
    }
    for (scenario, rule) in scenarios {
        match demonstrated.get_mut(rule) {
            Some(count) => *count += 1,
            None => report.scenario_failed(
                scenario,
                format!("names rule '{rule}', which the file does not declare"),
            ),
        }
    }
    for (rule, count) in demonstrated {
        if count == 0 {
            report.specification_problem(format!("rule '{rule}' has no scenario demonstrating it"));
        }
    }
}
