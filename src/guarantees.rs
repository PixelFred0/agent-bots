//! The chat flow's type guarantees (#76), checked by `cargo test` as
//! doctests: a platform that skips its intake, posts text it did not escape
//! or continues a reply the store did not check does not compile.
//!
//! Each check is a pair: an example that compiles (the allowed way) and one
//! that must not (the bypass), which differ only in the bypass, so a check
//! cannot pass because of an unrelated mistake in it. The error each bypass
//! fails with is named after `compile_fail`; rustdoc checks the code only
//! on nightly, so on stable the paired example is what keeps the check
//! honest.
//!
//! This module only re-exports the types the checks name; nothing in the
//! binary uses it. The checks see the crate from outside, so they test what
//! is private to the crate as a whole (fields, constructors, the key a
//! flow takes). What is private to one module inside the crate (a
//! platform's intake key, made only in its intake module) is checked by
//! the module layout and the review, as #81 describes.
//!
//! # Intake: a message reaches the flow only through its platform's intake
//!
//! [`admit`] makes a [`TurnItem`] for any key, and the flow takes only the
//! platform's own key ([`TurnNotes::Intake`]):
//!
//! ```no_run
//! use agent_bots::guarantees::*;
//!
//! struct Forged<M>(std::marker::PhantomData<M>);
//! impl<M> IntakeKey for Forged<M> {
//!     type Message = M;
//! }
//!
//! async fn answer<P: ChatPlatform>(
//!     flow: &Conversations<P>,
//!     route: &P::Route,
//!     msg: P::Message,
//!     item: TurnItem<P::Intake>,
//!     policy: TurnPolicy,
//! ) {
//!     let facts = Admission { allowlisted: true, from_bot: false, first_delivery: true };
//!     let _forged = admit(Forged(std::marker::PhantomData), facts, msg, String::new(), true);
//!     flow.answer("id", item, route, policy).await;
//! }
//! ```
//!
//! A key the code makes up does not reach the flow:
//!
//! ```compile_fail,E0308
//! use agent_bots::guarantees::*;
//!
//! struct Forged<M>(std::marker::PhantomData<M>);
//! impl<M> IntakeKey for Forged<M> {
//!     type Message = M;
//! }
//!
//! async fn answer<P: ChatPlatform>(
//!     flow: &Conversations<P>,
//!     route: &P::Route,
//!     msg: P::Message,
//!     item: TurnItem<P::Intake>,
//!     policy: TurnPolicy,
//! ) {
//!     let facts = Admission { allowlisted: true, from_bot: false, first_delivery: true };
//!     let forged = admit(Forged(std::marker::PhantomData), facts, msg, String::new(), true);
//!     flow.answer("id", forged.unwrap(), route, policy).await;
//! }
//! ```
//!
//! Nor does a [`TurnItem`] built without [`admit`]:
//!
//! ```compile_fail,E0451
//! use agent_bots::guarantees::*;
//!
//! async fn answer<P: ChatPlatform>(
//!     flow: &Conversations<P>,
//!     route: &P::Route,
//!     msg: P::Message,
//!     item: TurnItem<P::Intake>,
//!     policy: TurnPolicy,
//! ) {
//!     let item: TurnItem<P::Intake> = TurnItem { msg, task: String::new(), mentions_bot: true };
//!     flow.answer("id", item, route, policy).await;
//! }
//! ```
//!
//! # Escaping: a platform posts only text its own escaping made
//!
//! ```no_run
//! use agent_bots::guarantees::*;
//!
//! async fn post<A: ChatPlatform, B: ChatPlatform<Message = A::Message>>(
//!     a: &A,
//!     b: &B,
//!     at: &A::Message,
//!     footer: &FooterView<'_>,
//! ) {
//!     a.say(at, &Escaped::note("queued")).await;
//!     a.post_answer(at, Escaped::answer(a, "the answer", footer)).await;
//!     b.post_answer(at, Escaped::answer(b, "the answer", footer)).await;
//! }
//! ```
//!
//! Raw text is not [`Escaped`]:
//!
//! ```compile_fail,E0308
//! use agent_bots::guarantees::*;
//!
//! async fn post<A: ChatPlatform, B: ChatPlatform<Message = A::Message>>(
//!     a: &A,
//!     b: &B,
//!     at: &A::Message,
//!     footer: &FooterView<'_>,
//! ) {
//!     a.say(at, &Escaped::note("queued")).await;
//!     a.post_answer(at, vec![String::from("raw <!channel>")]).await;
//!     b.post_answer(at, Escaped::answer(b, "the answer", footer)).await;
//! }
//! ```
//!
//! Text escaped for one platform is not text for another:
//!
//! ```compile_fail,E0308
//! use agent_bots::guarantees::*;
//!
//! async fn post<A: ChatPlatform, B: ChatPlatform<Message = A::Message>>(
//!     a: &A,
//!     b: &B,
//!     at: &A::Message,
//!     footer: &FooterView<'_>,
//! ) {
//!     a.say(at, &Escaped::note("queued")).await;
//!     a.post_answer(at, Escaped::answer(a, "the answer", footer)).await;
//!     b.post_answer(at, Escaped::answer(a, "the answer", footer)).await;
//! }
//! ```
//!
//! And [`Escaped`] has no constructor that skips the platform's function:
//!
//! ```compile_fail,E0624
//! use agent_bots::guarantees::*;
//!
//! async fn post<A: ChatPlatform, B: ChatPlatform<Message = A::Message>>(
//!     a: &A,
//!     b: &B,
//!     at: &A::Message,
//!     footer: &FooterView<'_>,
//! ) {
//!     a.say(at, &Escaped::new(String::from("raw <!channel>"))).await;
//!     a.post_answer(at, Escaped::answer(a, "the answer", footer)).await;
//!     b.post_answer(at, Escaped::answer(b, "the answer", footer)).await;
//! }
//! ```
//!
//! # Replies: a run is continued only after the store checked it
//!
//! ```no_run
//! use agent_bots::guarantees::*;
//!
//! async fn reply<P: ChatPlatform>(
//!     flow: &Conversations<P>,
//!     turn: Turn<P::Message>,
//!     route: &P::Route,
//!     store: &Store,
//!     run: Conversation,
//! ) -> anyhow::Result<()> {
//!     let checked = check_reply(store, P::PLATFORM, run, std::path::Path::new("/project"))?;
//!     flow.answer_turn("id", turn, route, checked.ok()).await;
//!     Ok(())
//! }
//! ```
//!
//! A stored run is not a [`CheckedReply`]:
//!
//! ```compile_fail,E0308
//! use agent_bots::guarantees::*;
//!
//! async fn reply<P: ChatPlatform>(
//!     flow: &Conversations<P>,
//!     turn: Turn<P::Message>,
//!     route: &P::Route,
//!     store: &Store,
//!     run: Conversation,
//! ) -> anyhow::Result<()> {
//!     let _ = store;
//!     flow.answer_turn("id", turn, route, Some(run)).await;
//!     Ok(())
//! }
//! ```
//!
//! And only [`check_reply`] makes one:
//!
//! ```compile_fail,E0423
//! use agent_bots::guarantees::*;
//!
//! async fn reply<P: ChatPlatform>(
//!     flow: &Conversations<P>,
//!     turn: Turn<P::Message>,
//!     route: &P::Route,
//!     store: &Store,
//!     run: Conversation,
//! ) -> anyhow::Result<()> {
//!     let _ = store;
//!     flow.answer_turn("id", turn, route, Some(CheckedReply(run))).await;
//!     Ok(())
//! }
//! ```

pub use crate::core::conversation::{
    Admission, ChatPlatform, CheckedReply, Conversations, Escaped, FooterView, IntakeKey, Turn,
    TurnItem, TurnNotes, TurnPolicy, admit, check_reply,
};
pub use crate::core::store::{Conversation, Store};
