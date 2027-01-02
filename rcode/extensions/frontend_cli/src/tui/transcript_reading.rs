use super::*;

const TRANSCRIPT_CACHE_MARGIN: usize = 1_024;

/// CLI-API-07: reserve one content cell on each side, shedding it on narrow surfaces.
fn horizontal_inset(width: usize) -> usize {
    usize::from(width >= 3)
}

pub(super) fn horizontal_content_width(width: usize) -> usize {
    width.saturating_sub(horizontal_inset(width).saturating_mul(2))
}

pub(super) fn horizontal_content_area(area: ratatui::layout::Rect) -> ratatui::layout::Rect {
    let width = usize::from(area.width);
    let inset = horizontal_inset(width) as u16;
    ratatui::layout::Rect::new(
        area.x.saturating_add(inset),
        area.y,
        horizontal_content_width(width) as u16,
        area.height,
    )
}

/// Row widths derived from one transcript surface width.
///
/// Ordinary rows wrap within the inset content width, while four-sided tool
/// result frames span the full surface width (`CLI-API-07`, `CLI-API-10`).
/// Keeping both widths in the projection and layout-cache identity prevents
/// narrow surfaces with the same content width but different insets from
/// reusing an incorrect frame layout.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) struct TranscriptLayout {
    pub(super) content_width: usize,
    pub(super) frame_width: usize,
}

impl TranscriptLayout {
    pub(super) fn from_surface_width(width: usize) -> Self {
        Self {
            content_width: horizontal_content_width(width),
            frame_width: width,
        }
    }

    pub(super) fn from_area(area: ratatui::layout::Rect) -> Self {
        Self::from_surface_width(usize::from(area.width))
    }

    /// A single width for both ordinary rows and frames.
    pub(super) fn uniform(width: usize) -> Self {
        Self {
            content_width: width,
            frame_width: width,
        }
    }
}

impl From<usize> for TranscriptLayout {
    fn from(width: usize) -> Self {
        Self::uniform(width)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct TranscriptAnchor {
    pub(super) block: u64,
    pub(super) source_line: usize,
    pub(super) visual_row: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TranscriptReading {
    FollowTail,
    Manual(TranscriptAnchor),
}

impl Default for TranscriptReading {
    fn default() -> Self {
        Self::FollowTail
    }
}

struct CachedVisualRow {
    index: usize,
    anchor: Option<TranscriptAnchor>,
    full_width: bool,
    line: Line<'static>,
}

#[derive(Default)]
pub(super) struct TranscriptProjection {
    valid: bool,
    layout: TranscriptLayout,
    capacity: usize,
    highlight: bool,
    show_thinking: bool,
    show_tool_output: bool,
    tool_result_mode: ToolResultMode,
    notification_grouping: NotificationGrouping,
    merge_notifications: bool,
    total: usize,
    start: usize,
    rows: Vec<CachedVisualRow>,
    anchor_indices: HashMap<TranscriptAnchor, usize>,
    deferred_anchor: Option<TranscriptAnchor>,
    fallback_anchor: Option<TranscriptAnchor>,
}

impl TranscriptProjection {
    pub(super) fn invalidate(&mut self) {
        self.valid = false;
    }

    fn matches(&self, model: &TuiModel, layout: TranscriptLayout, height: usize) -> bool {
        self.valid
            && self.layout == layout
            && self.capacity >= height
            && self.highlight == model.highlight
            && self.show_thinking == model.show_thinking
            && self.show_tool_output == model.show_tool_output
            && self.tool_result_mode == model.tool_result_mode
            && self.notification_grouping == model.notification_grouping
            && self.merge_notifications == model.merge_notifications
    }

    fn install(
        &mut self,
        layout: TranscriptLayout,
        capacity: usize,
        highlight: bool,
        show_thinking: bool,
        show_tool_output: bool,
        tool_result_mode: ToolResultMode,
        notification_grouping: NotificationGrouping,
        merge_notifications: bool,
        total: usize,
        rows: Vec<ProjectedVisualRow>,
    ) {
        self.layout = layout;
        self.capacity = capacity;
        self.highlight = highlight;
        self.show_thinking = show_thinking;
        self.show_tool_output = show_tool_output;
        self.tool_result_mode = tool_result_mode;
        self.notification_grouping = notification_grouping;
        self.merge_notifications = merge_notifications;
        self.total = total;
        self.start = rows.first().map_or(total, |row| row.index);
        self.rows.clear();
        self.anchor_indices.clear();
        self.anchor_indices.reserve(rows.len());
        for row in &rows {
            if let Some(anchor) = row.anchor {
                self.anchor_indices.entry(anchor).or_insert(row.index);
            }
            for &alias in &row.aliases {
                self.anchor_indices.entry(alias).or_insert(row.index);
            }
        }
        self.rows.extend(rows.into_iter().map(|row| {
            let ProjectedVisualRow {
                index,
                anchor,
                full_width,
                line,
                ..
            } = row;
            CachedVisualRow {
                index,
                anchor,
                full_width,
                line,
            }
        }));
        self.deferred_anchor = None;
        self.fallback_anchor = None;
        self.valid = true;
    }

    fn row_index(&self, anchor: TranscriptAnchor) -> Option<usize> {
        self.anchor_indices.get(&anchor).copied()
    }

    pub(super) fn row_anchor(&self, index: usize) -> Option<TranscriptAnchor> {
        let offset = index.checked_sub(self.start)?;
        let row = self.rows.get(offset)?;
        (row.index == index).then_some(row.anchor).flatten()
    }
    pub(super) fn deferred_anchor(&self) -> Option<TranscriptAnchor> {
        self.deferred_anchor
    }

    pub(super) fn fallback_anchor(&self) -> Option<TranscriptAnchor> {
        self.fallback_anchor
    }

    pub(super) fn set_deferred_anchor(
        &mut self,
        anchor: TranscriptAnchor,
        fallback: Option<TranscriptAnchor>,
    ) {
        self.deferred_anchor = Some(anchor);
        self.fallback_anchor = fallback;
    }

    pub(super) fn clear_deferred_anchor(&mut self) {
        self.deferred_anchor = None;
        self.fallback_anchor = None;
    }
}

impl TuiModel {
    fn projection_capacity(height: usize) -> usize {
        height.saturating_add(TRANSCRIPT_CACHE_MARGIN.saturating_mul(2)).max(1)
    }

    fn build_transcript_projection(
        &mut self,
        layout: TranscriptLayout,
        height: usize,
        anchor: Option<TranscriptAnchor>,
        window_start: Option<usize>,
    ) -> Option<usize> {
        let capacity = Self::projection_capacity(height);
        let (total, start, rows, matched_anchor, fallback_index) =
            self.transcript_visual_projection(layout, Some(capacity), anchor, window_start);
        let merged = self.merged_display_lines();
        let lines: &[TuiLine] = merged.as_deref().unwrap_or(&self.lines);
        let anchor_is_filtered = anchor.is_some_and(|anchor| {
            lines.iter().any(|line| {
                line.block == Some(anchor.block)
                    && line.source_line == anchor.source_line
                    && line.notification_kind.is_some_and(|kind| {
                        notification_is_hidden(&self.hidden_notifications, kind)
                    })
            })
        });
        let anchor_is_retained = anchor.is_some_and(|anchor| {
            lines.iter().any(|line| {
                line.block == Some(anchor.block) && line.source_line == anchor.source_line
            })
        });
        let filter_anchor = anchor.is_some_and(|anchor| self.filter_anchor == Some(anchor));

        if anchor.is_some() && matched_anchor.is_none() {
            if let Some(fallback_index) = fallback_index {
                let fallback_index = clamp_visual_scroll(fallback_index, total, height);
                let window_start = fallback_index.saturating_sub(capacity / 2);
                let (total, _, rows, _, _) = self.transcript_visual_projection(
                    layout,
                    Some(capacity),
                    None,
                    Some(window_start),
                );
                let fallback_anchor = rows
                    .iter()
                    .find(|row| row.index == fallback_index)
                    .and_then(|row| row.anchor);
                self.projection.install(
                    layout,
                    capacity,
                    self.highlight,
                    self.show_thinking,
                    self.show_tool_output,
                    self.tool_result_mode,
                    self.notification_grouping,
                    self.merge_notifications,
                    total,
                    rows,
                );
                if let Some(anchor) = anchor.filter(|_| {
                    anchor_is_filtered || (filter_anchor && anchor_is_retained)
                }) {
                    self.projection
                        .set_deferred_anchor(anchor, fallback_anchor);
                    return Some(fallback_index);
                }
                if let Some(anchor) = fallback_anchor {
                    self.reading = TranscriptReading::Manual(anchor);
                    return Some(fallback_index);
                }
                self.reading = TranscriptReading::FollowTail;
                return None;
            }
            if let Some(anchor) =
                anchor.filter(|_| anchor_is_filtered || (filter_anchor && anchor_is_retained))
            {
                self.projection.install(
                    layout,
                    capacity,
                    self.highlight,
                    self.show_thinking,
                    self.show_tool_output,
                    self.tool_result_mode,
                    self.notification_grouping,
                    self.merge_notifications,
                    total,
                    rows,
                );
                self.projection.set_deferred_anchor(anchor, None);
                return Some(visual_scroll_max(total, height));
            }
            self.reading = TranscriptReading::FollowTail;
        }

        let reading_index = matched_anchor.or_else(|| {
            anchor.and_then(|anchor| {
                rows.iter()
                    .find(|row| row.anchor == Some(anchor))
                    .map(|row| row.index)
            })
        });
        self.projection.install(
            layout,
            capacity,
            self.highlight,
            self.show_thinking,
            self.show_tool_output,
            self.tool_result_mode,
            self.notification_grouping,
            self.merge_notifications,
            total,
            rows,
        );
        if let (Some(anchor), Some(index)) = (anchor, reading_index) {
            if filter_anchor && index > visual_scroll_max(total, height) {
                let start = visual_scroll_max(total, height);
                let fallback_anchor = self.projection.row_anchor(start);
                self.projection
                    .set_deferred_anchor(anchor, fallback_anchor);
                return Some(start);
            }
            if filter_anchor {
                self.filter_anchor = None;
            }
        }
        if let Some(index) = reading_index {
            Some(index)
        } else if matches!(self.reading, TranscriptReading::FollowTail) {
            Some(visual_scroll_max(total, height))
        } else {
            let _ = start;
            None
        }
    }

    pub(super) fn ensure_transcript_projection(
        &mut self,
        layout: impl Into<TranscriptLayout>,
        height: usize,
    ) -> usize {
        let layout = layout.into();
        if !self.projection.matches(self, layout, height) {
            let anchor = match self.reading {
                TranscriptReading::FollowTail => None,
                TranscriptReading::Manual(anchor) => Some(anchor),
            };
            return self
                .build_transcript_projection(layout, height, anchor, None)
                .unwrap_or_else(|| visual_scroll_max(self.projection.total, height));
        }
        match self.reading {
            TranscriptReading::FollowTail => visual_scroll_max(self.projection.total, height),
            TranscriptReading::Manual(anchor) => {
                if self.projection.deferred_anchor() == Some(anchor) {
                    if let Some(index) = self.projection.row_index(anchor) {
                        let start = clamp_visual_scroll(index, self.projection.total, height);
                        if start == index {
                            self.projection.clear_deferred_anchor();
                            if self.filter_anchor == Some(anchor) {
                                self.filter_anchor = None;
                            }
                        } else {
                            let fallback = self.projection.row_anchor(start);
                            self.projection.set_deferred_anchor(anchor, fallback);
                        }
                        start
                    } else {
                        self.projection
                            .fallback_anchor()
                            .and_then(|fallback| self.projection.row_index(fallback))
                            .unwrap_or_else(|| {
                                visual_scroll_max(self.projection.total, height)
                            })
                    }
                } else {
                    self.projection
                        .row_index(anchor)
                        .unwrap_or_else(|| visual_scroll_max(self.projection.total, height))
                }
            }
        }
    }

    fn refill_transcript_window(
        &mut self,
        layout: TranscriptLayout,
        height: usize,
        start: usize,
    ) {
        let capacity = Self::projection_capacity(height);
        let window_start = start.saturating_sub(TRANSCRIPT_CACHE_MARGIN);
        let deferred_anchor = self.projection.deferred_anchor();
        let (total, _, rows, _, _) = self.transcript_visual_projection(
            layout,
            Some(capacity),
            None,
            Some(window_start),
        );
        self.projection.install(
            layout,
            capacity,
            self.highlight,
            self.show_thinking,
            self.show_tool_output,
            self.tool_result_mode,
            self.notification_grouping,
            self.merge_notifications,
            total,
            rows,
        );
        if let Some(anchor) = deferred_anchor {
            let fallback = self.projection.row_anchor(start);
            self.projection.set_deferred_anchor(anchor, fallback);
        }
    }

    pub(super) fn scroll_transcript(&mut self, motion: ScrollMotion) -> bool {
        if self.viewport_height == 0 {
            return false;
        }
        let layout = if self.transcript_viewport_width > 0 {
            TranscriptLayout::from_surface_width(self.transcript_viewport_width)
        } else if self.viewport_width > 0 {
            TranscriptLayout::uniform(self.viewport_width)
        } else {
            return false;
        };
        let height = self.viewport_height;
        let start = self.ensure_transcript_projection(layout, height);
        let total = self.projection.total;
        let max_start = visual_scroll_max(total, height);
        let start = clamp_visual_scroll(start, total, height);
        let target = clamp_visual_scroll(motion.apply(start, total, height), total, height);
        let returns_to_tail = matches!(motion, ScrollMotion::Last)
            || (matches!(motion, ScrollMotion::LineDown | ScrollMotion::PageDown)
                && target == max_start);
        if target == start && !(returns_to_tail && self.reading != TranscriptReading::FollowTail) {
            if self.filter_anchor.is_some() || self.projection.deferred_anchor().is_some() {
                if let Some(anchor) = self
                    .projection
                    .row_anchor(start)
                    .or_else(|| self.projection.fallback_anchor())
                {
                    self.reading = TranscriptReading::Manual(anchor);
                }
                self.filter_anchor = None;
                self.projection.clear_deferred_anchor();
            }
            return false;
        }
        if returns_to_tail {
            self.reading = TranscriptReading::FollowTail;
            self.filter_anchor = None;
            self.projection.clear_deferred_anchor();
            return true;
        }

        let anchor = self
            .projection
            .row_anchor(target)
            .or_else(|| {
                self.refill_transcript_window(layout, height, target);
                self.projection.row_anchor(target)
            });
        if let Some(anchor) = anchor {
            self.reading = TranscriptReading::Manual(anchor);
            self.filter_anchor = None;
            self.projection.clear_deferred_anchor();
            true
        } else {
            false
        }
    }

    pub(super) fn render_transcript(&mut self, frame: &mut Frame, area: ratatui::layout::Rect) {
        let content = horizontal_content_area(area);
        let layout = TranscriptLayout::from_area(area);
        let width = layout.frame_width;
        let height = usize::from(area.height);
        self.viewport_width = usize::from(content.width);
        let previous_width = self.transcript_viewport_width;
        let viewport_changed = previous_width > 0
            && self.viewport_height > 0
            && (previous_width != width || self.viewport_height != height);
        if viewport_changed
            && (self.filter_anchor.is_some() || self.projection.deferred_anchor().is_some())
        {
            let previous_layout = TranscriptLayout::from_surface_width(previous_width);
            let start = self.ensure_transcript_projection(previous_layout, self.viewport_height);
            let anchor = self
                .projection
                .row_anchor(start)
                .or_else(|| self.projection.fallback_anchor());
            self.reading = anchor.map_or(TranscriptReading::FollowTail, TranscriptReading::Manual);
            self.filter_anchor = None;
            self.projection.clear_deferred_anchor();
        }
        self.transcript_viewport_width = width;
        self.viewport_height = height;
        if area.width == 0 || area.height == 0 {
            self.tool_spinner_visible = false;
            self.tool_spinner_frame = 0;
            return;
        }

        let start = self.ensure_transcript_projection(layout, height);
        let start = clamp_visual_scroll(start, self.projection.total, height);
        let cached_end = self.projection.start.saturating_add(self.projection.rows.len());
        if start < self.projection.start || start.saturating_add(height) > cached_end {
            self.refill_transcript_window(layout, height, start);
        }
        if let TranscriptReading::Manual(anchor) = self.reading {
            if self.projection.row_index(anchor) == Some(start) {
                if let Some(primary) = self.projection.row_anchor(start) {
                    if primary != anchor {
                        self.reading = TranscriptReading::Manual(primary);
                    }
                }
            } else if self.projection.deferred_anchor() != Some(anchor) {
                if let Some(anchor) = self.projection.row_anchor(start) {
                    self.reading = TranscriptReading::Manual(anchor);
                } else {
                    self.refill_transcript_window(layout, height, start);
                    if let Some(anchor) = self.projection.row_anchor(start) {
                        self.reading = TranscriptReading::Manual(anchor);
                    } else {
                        self.reading = TranscriptReading::FollowTail;
                    }
                }
            }
        }

        let end = start.saturating_add(height).min(self.projection.total);
        let local_start = start.saturating_sub(self.projection.start);
        let local_end = end
            .saturating_sub(self.projection.start)
            .min(self.projection.rows.len());
        let live_running = self.streams.tool_executions.values().any(|state| {
            state.live && state.presentation.status == ToolPresentationStatus::Running
        });
        let live_running_blocks = if live_running {
            self.streams
                .tool_executions
                .values()
                .filter(|state| {
                    state.live
                        && state.presentation.status == ToolPresentationStatus::Running
                })
                .map(|state| state.block)
                .collect::<HashSet<_>>()
        } else {
            HashSet::new()
        };
        let spinner_frame =
            TOOL_SPINNER_FRAMES[self.tool_spinner_frame % TOOL_SPINNER_FRAMES.len()];
        let mut spinner_visible = false;
        for (offset, row) in self.projection.rows[local_start..local_end]
            .iter()
            .enumerate()
        {
            let mut line = row.line.clone();
            if live_running {
                if let Some(anchor) = row.anchor {
                    if anchor.source_line == 0
                        && anchor.visual_row == 0
                        && live_running_blocks.contains(&anchor.block)
                        && paint_live_tool_spinner(&mut line, spinner_frame)
                    {
                        spinner_visible = true;
                    }
                }
            }
            let y = content.y.saturating_add(offset as u16);
            let row_area = if row.full_width {
                ratatui::layout::Rect::new(area.x, y, area.width, 1)
            } else {
                ratatui::layout::Rect::new(content.x, y, content.width, 1)
            };
            if row_area.width > 0 {
                frame.render_widget(Paragraph::new(line), row_area);
            }
        }
        self.tool_spinner_visible = spinner_visible;
        if !spinner_visible {
            self.tool_spinner_frame = 0;
        }
        let buffer = frame.buffer_mut();
        for (offset, row) in self.projection.rows[local_start..local_end]
            .iter()
            .enumerate()
        {
            if let Some(background) = row.line.style.bg {
                buffer.set_style(
                    ratatui::layout::Rect::new(
                        area.x,
                        content.y.saturating_add(offset as u16),
                        area.width,
                        1,
                    ),
                    Style::default().bg(background),
                );
            }
        }
    }
}
