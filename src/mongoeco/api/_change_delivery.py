"""Deliver committed engine effects for collection and namespace operations."""

from contextlib import contextmanager, suppress


def prepare_change_watch(adapter, hub):
    # Lazy clients establish the registration when they connect.
    with suppress(RuntimeError):
        adapter._prepare_change_watch(hub)


def prepare_change_delivery(adapter, hub, *, session=None, read_only=False):
    if not adapter._prepare_change_delivery(hub, read_only=read_only, session=session):
        return False
    if (
        hub is None
        or session is None
        or not session.in_transaction
        or adapter.capabilities.change_delivery
        not in {"commit-sequence", "transactional-outbox"}
    ):
        return True
    session.register_transaction_hooks(
        f"change_outbox_dispatch:{id(adapter.engine)}:{id(hub)}",
        commit=lambda _session: dispatch_change_delivery(adapter, hub),
    )
    return True


def dispatch_change_delivery(adapter, hub, *, session=None):
    if session is not None and session.in_transaction:
        return
    try:
        adapter.dispatch_committed_changes(hub)
    except Exception as exc:
        if hub is not None:
            mark_failure = getattr(hub, "mark_publish_failure", None)
            if callable(mark_failure):
                mark_failure(exc)


@contextmanager
def change_delivery_scope(adapter, hub, *, session=None, read_only=False):
    """Dispatch even when a request fails after committing some of its effects."""
    prepared = prepare_change_delivery(
        adapter, hub, session=session, read_only=read_only
    )
    try:
        yield
    finally:
        if prepared:
            dispatch_change_delivery(adapter, hub, session=session)
