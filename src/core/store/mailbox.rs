//! The assistant mailbox's delivery marks: an outbox item the bridge has
//! handed to the chat side and not yet acknowledged (`bridges::mailbox`).
//!
//! A mark is written before the item goes to the chat and turns `delivered`
//! when the chat accepted it; acknowledging clears it. After a restart, a
//! mark still `delivering` says the chat may or may not have the item, and
//! one `delivered` that only the acknowledgement is missing. A mark holds
//! the item's text hash, never its text, and applies only to an item with
//! the same hash, so an assistant that starts its ids again from 1 is not
//! mistaken for the old items.

use rusqlite::{OptionalExtension, params};

use super::Store;

/// A delivery mark of one outbox item.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeliveryMark {
    /// When the item was first handed to the chat, unix milliseconds.
    pub first_tried_at: i64,
    /// Whether the chat accepted it.
    pub delivered: bool,
}

impl Store {
    /// The mark of item `item` of `conversation`, if one was written for
    /// an item with this `text_hash`.
    pub fn delivery_mark(
        &self,
        conversation: &str,
        item: i64,
        text_hash: i64,
    ) -> anyhow::Result<Option<DeliveryMark>> {
        let mark = self
            .lock()?
            .query_row(
                "SELECT first_tried_at, delivered FROM mailbox_deliveries
                 WHERE conversation = ?1 AND item_id = ?2 AND text_hash = ?3",
                params![conversation, item, text_hash],
                |row| {
                    Ok(DeliveryMark {
                        first_tried_at: row.get(0)?,
                        delivered: row.get(1)?,
                    })
                },
            )
            .optional()?;
        Ok(mark)
    }

    /// Marks the item as being handed to the chat at `now` (unix ms). A
    /// mark of the same item and text keeps its first time; one of another
    /// text (an assistant that started its ids again) is replaced.
    pub fn mark_delivering(
        &self,
        conversation: &str,
        item: i64,
        text_hash: i64,
        now: i64,
    ) -> anyhow::Result<()> {
        self.lock()?.execute(
            "INSERT INTO mailbox_deliveries (conversation, item_id, text_hash, first_tried_at, delivered)
             VALUES (?1, ?2, ?3, ?4, 0)
             ON CONFLICT(conversation, item_id) DO UPDATE SET
             text_hash = excluded.text_hash, first_tried_at = excluded.first_tried_at, delivered = 0
             WHERE text_hash != excluded.text_hash",
            params![conversation, item, text_hash, now],
        )?;
        Ok(())
    }

    /// Marks the item as accepted by the chat.
    pub fn mark_delivered(&self, conversation: &str, item: i64) -> anyhow::Result<()> {
        self.lock()?.execute(
            "UPDATE mailbox_deliveries SET delivered = 1 WHERE conversation = ?1 AND item_id = ?2",
            params![conversation, item],
        )?;
        Ok(())
    }

    /// Clears the marks of the conversation's items up to `through`, as
    /// the acknowledgement does in the mailbox.
    pub fn clear_delivery_marks(&self, conversation: &str, through: i64) -> anyhow::Result<()> {
        self.lock()?.execute(
            "DELETE FROM mailbox_deliveries WHERE conversation = ?1 AND item_id <= ?2",
            params![conversation, through],
        )?;
        Ok(())
    }

    /// Drops marks first written before `before` (unix ms): items whose
    /// acknowledgement never went through, kept no longer than that.
    pub fn prune_delivery_marks(&self, before: i64) -> anyhow::Result<usize> {
        Ok(self.lock()?.execute(
            "DELETE FROM mailbox_deliveries WHERE first_tried_at < ?1",
            params![before],
        )?)
    }
}
