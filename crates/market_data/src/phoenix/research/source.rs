//! Keep research results from live archives separate from externally
//! supplied historical rows and synthetic test data.

/// Where a reader's rows come from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Source {
    /// The recorder's own streams: the measured receive clock.
    LiveArchive,
    /// A history import, on a reconstructed clock.
    History {
        dataset_revision: u32,
        sha256: String,
    },
    /// Rows a test or tool made.
    Synthetic,
}

impl Source {
    /// The label evidence carries, so live observations, historical replay
    /// and synthetic fixtures are never mixed: `live`, `historical` or
    /// `synthetic`.
    pub fn label(&self) -> &'static str {
        match self {
            Self::LiveArchive => "live",
            Self::History { .. } => "historical",
            Self::Synthetic => "synthetic",
        }
    }

    /// The source's name in CSV files: `live_archive`, `history` or
    /// `synthetic`.
    pub fn name(&self) -> &'static str {
        match self {
            Self::LiveArchive => "live_archive",
            Self::History { .. } => "history",
            Self::Synthetic => "synthetic",
        }
    }
}
