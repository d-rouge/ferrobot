use domain::strategy::{
    Action, ActionKind, ActionRejection, Decision, Readiness, StepInput, StopSpec,
};
use domain::trace::Direction;

fn precedence(action: &Action) -> u8 {
    match action.kind() {
        ActionKind::Exit => 0,
        ActionKind::Reduce => 1,
        ActionKind::UpdateProtection => 2,
        ActionKind::CancelEntry => 3,
        ActionKind::Enter => 4,
    }
}

/// Reject every participant in a conflict. Unrelated requests still go to
/// risk, which resolves distances and performs final instrument rounding.
pub(super) fn validate(decision: &mut Decision, input: &StepInput) -> Vec<ActionRejection> {
    let actions = &mut decision.actions;
    actions.sort_by_key(precedence);
    let has = |kind| actions.iter().any(|a| a.kind() == kind);
    let exit_reduce = has(ActionKind::Exit) && has(ActionKind::Reduce);
    let duplicates: Vec<_> = actions
        .chunk_by(|a, b| a.kind() == b.kind())
        .filter(|group| group.len() > 1)
        .filter_map(|group| group.first().map(Action::kind))
        .collect();
    let mut rejections = Vec::<ActionRejection>::new();
    actions.retain(|action| {
        let kind = action.kind();
        let reason = match action {
            _ if duplicates.contains(&kind) => "duplicate_action",
            Action::Exit { .. } | Action::Reduce { .. } if exit_reduce => "conflicting_exit_reduce",
            Action::Enter { .. } if decision.readiness != Readiness::Ready => "strategy_not_ready",
            Action::Enter { .. } if input.trade.is_some() => "trade_already_open",
            Action::Enter { .. } if input.pending_entry.is_some() => "entry_already_pending",
            Action::UpdateProtection {
                stop: Some(StopSpec::Price(price)),
                ..
            } => {
                let tighter = input.trade.as_ref().is_some_and(|trade| {
                    price.is_finite()
                        && *price > 0.0
                        && match trade.direction {
                            Direction::Long => *price > trade.current_stop,
                            Direction::Short => *price < trade.current_stop,
                        }
                });
                if tighter {
                    return true;
                }
                "invalid_protective_stop"
            }
            _ => return true,
        };
        if rejections.last().is_none_or(|r| r.action != kind) {
            rejections.push(ActionRejection {
                action: kind,
                reason: reason.into(),
            });
            decision.diagnostics.reason_codes.push(reason.into());
        }
        false
    });
    rejections
}
