//! The note for applications on memory writes and room in a run's record
//! (`docs/rakka-agent-memory-writes-upgrade.md`, issue #259) states the bounds
//! an application plans against. Each figure it states sits next to the
//! constant it comes from, and this holds the pair to the code, so a change to
//! a bound fails here until the note says the new value.

use rakka_agent::{
    AGENT_COMMUNAL_CLAIM_EVIDENCE_REF_MAX_BYTES, AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES,
    AGENT_GOAL_EVIDENCE_ARTIFACT_MAX_BYTES, AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES,
    AGENT_RUN_MATERIALIZED_MAX_BYTES, AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES,
    AGENT_RUN_STATE_GROWTH_RESERVE_BYTES,
};

const NOTE_SOURCE: &str = include_str!("../../../docs/rakka-agent-memory-writes-upgrade.md");

/// The note with its line wrapping undone, so a figure that wraps onto the
/// next line still reads as one phrase.
fn note() -> String {
    NOTE_SOURCE.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// A whole number of KiB, as the note writes it: `16 KiB`.
fn kib(bytes: usize) -> String {
    assert!(
        bytes.is_multiple_of(1024),
        "{bytes} bytes is not a whole number of KiB"
    );
    format!("{} KiB", bytes / 1024)
}

/// A byte count with a thousands separator, as the note writes it: `2,048`.
fn grouped(bytes: usize) -> String {
    let digits = bytes.to_string();
    let mut out = String::new();
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

#[test]
fn the_note_states_the_room_at_its_current_value() {
    let room = AGENT_RUN_MATERIALIZED_MAX_BYTES - AGENT_RUN_STATE_GROWTH_RESERVE_BYTES;
    let stated = format!(
        "{} (`AGENT_RUN_MATERIALIZED_MAX_BYTES` less `AGENT_RUN_STATE_GROWTH_RESERVE_BYTES`)",
        kib(room)
    );
    assert!(
        note().contains(&stated),
        "the note should state the room as \"{stated}\""
    );
}

#[test]
fn the_note_states_each_bound_next_to_its_constant() {
    for (constant, value) in [
        (
            "AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES",
            kib(AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES),
        ),
        (
            "AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES",
            kib(AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES),
        ),
        (
            "AGENT_COMMUNAL_CLAIM_EVIDENCE_REF_MAX_BYTES",
            format!(
                "{} bytes",
                grouped(AGENT_COMMUNAL_CLAIM_EVIDENCE_REF_MAX_BYTES)
            ),
        ),
        (
            "AGENT_GOAL_EVIDENCE_ARTIFACT_MAX_BYTES",
            format!("{} bytes", grouped(AGENT_GOAL_EVIDENCE_ARTIFACT_MAX_BYTES)),
        ),
        (
            "AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES",
            format!(
                "{} bytes",
                grouped(AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES)
            ),
        ),
    ] {
        let stated = format!("`{constant}` ({value})");
        assert!(
            note().contains(&stated),
            "the note should state \"{stated}\""
        );
    }
}

#[test]
fn grouping_matches_the_notes_style() {
    assert_eq!(grouped(1024), "1,024");
    assert_eq!(grouped(512), "512");
    assert_eq!(grouped(81_920), "81,920");
}
