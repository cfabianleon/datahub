"""Inspect the platform instance registry: the connections connectors claimed, and the
instance a consumer (Spark, Tableau, LookML, ...) resolves for an address. Also removes
a pipeline from a claim when its recipe is gone, and lets an admin claim a server."""

import json
from dataclasses import asdict, dataclass, field, replace
from typing import Callable, Dict, List, Optional

import click

from datahub.configuration.common import OperationalError
from datahub.emitter.mce_builder import make_dataplatform_instance_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import EmitMode
from datahub.ingestion.connection_registry.claims import (
    is_conflicted,
    is_disputed,
    release_pipeline_claim,
)
from datahub.ingestion.connection_registry.namespace import (
    NORMALIZER_VERSION,
    ConnectionKey,
    make_connection_key,
)
from datahub.ingestion.graph.client import (
    DataHubGraph,
    PlatformInstanceSnapshot,
    PlatformInstanceSnapshotEntry,
    get_default_graph,
)
from datahub.ingestion.graph.config import ClientMode
from datahub.metadata.schema_classes import (
    DataPlatformConnectionClaimOriginClass,
    DataPlatformConnectionClaimStateClass,
    DataPlatformConnectionConflictClass,
    DataPlatformConnectionInfoClass,
    StatusClass,
)
from datahub.metadata.urns import DataPlatformInstanceUrn, DataPlatformUrn
from datahub.upgrade import upgrade


@dataclass(frozen=True)
class ClaimRow:
    urn: str
    platform: str
    namespace: str
    instance: Optional[str]
    env: Optional[str]
    state: str
    origin: str
    claimed_by: List[str]
    fingerprints: List[str]
    deleted: bool
    # Pipelines that ingest this server with another instance (None: no instance).
    conflicts: Dict[str, Optional[str]] = field(default_factory=dict)
    # True while recipes disagree on the instance (no instance counts as one).
    disputed: bool = False
    # True while that disagreement keeps consumers from resolving it: the claim never
    # resolved with every recipe agreeing. A disputed claim otherwise keeps resolving.
    conflicted: bool = False
    # The connection this address is an alias of; it resolves to that claim's instance.
    alias_of: Optional[str] = None


@dataclass(frozen=True)
class Resolution:
    # The typed address is not kept: a JDBC URL may carry credentials, and this is printed.
    platform: Optional[str]
    namespace: Optional[str]
    key: Optional[str]
    urn: Optional[str]
    claim: Optional[ClaimRow]
    in_snapshot: bool
    resolved_instance: Optional[str]
    resolved_env: Optional[str]
    verdict: str
    # Set when the server builds keys with other rules than this CLI, so keys may not match.
    server_normalizer_version: Optional[int] = None


def _instance_id(instance_urn: Optional[str]) -> Optional[str]:
    if not instance_urn:
        return None
    return DataPlatformInstanceUrn.from_string(instance_urn).instance


def _stored_claim_row(graph: DataHubGraph, urn: str) -> Optional[ClaimRow]:
    info = graph.get_aspect(urn, DataPlatformConnectionInfoClass)
    if info is None:
        return None
    status = graph.get_aspect(urn, StatusClass)
    return _claim_row(urn, info, deleted=bool(status and status.removed))


def _claim_row(
    urn: str, info: DataPlatformConnectionInfoClass, deleted: bool
) -> ClaimRow:
    return ClaimRow(
        urn=urn,
        platform=DataPlatformUrn.from_string(info.platform).platform_name,
        namespace=info.connectionNamespace,
        instance=_instance_id(info.instance),
        env=str(info.env) if info.env is not None else None,
        state=str(info.state),
        origin=str(info.origin),
        claimed_by=list(info.claimedBy),
        fingerprints=list(info.fingerprints),
        deleted=deleted,
        conflicts={c.pipeline: _instance_id(c.instance) for c in info.conflicts},
        disputed=is_disputed(info),
        conflicted=is_conflicted(info),
        alias_of=info.aliasOf,
    )


def list_claims(
    graph: DataHubGraph,
    platform: Optional[str] = None,
    claimed_by: Optional[str] = None,
    state: Optional[str] = None,
    include_deleted: bool = False,
    conflicted_only: bool = False,
) -> Optional[List[ClaimRow]]:
    """None when the server does not serve the platform instance registry."""
    stored = graph.get_platform_instance_claims(include_soft_deleted=include_deleted)
    if stored is None:
        return None
    by_urn = {claim.urn: claim.info for claim in stored}
    rows = []
    for claim in stored:
        if claim.removed and not include_deleted:
            continue
        row = _claim_row(claim.urn, claim.info, deleted=claim.removed)
        target = by_urn.get(row.alias_of) if row.alias_of else None
        if target is not None:
            # An alias has no conflicts of its own; GMS resolves it in its target's state.
            row = replace(
                row, disputed=is_disputed(target), conflicted=is_conflicted(target)
            )
        if platform and row.platform != platform.lower():
            continue
        if claimed_by and claimed_by not in row.claimed_by + list(row.conflicts):
            continue
        if conflicted_only and not row.disputed:
            continue
        if state and row.state != state.upper():
            continue
        rows.append(row)
    return sorted(rows, key=lambda r: (r.platform, r.namespace))


def resolve_address(
    graph: DataHubGraph, address: str, platform: Optional[str]
) -> Resolution:
    key = make_connection_key(address, platform)
    if key is None:
        return Resolution(
            platform=platform,
            namespace=None,
            key=None,
            urn=None,
            claim=None,
            in_snapshot=False,
            resolved_instance=None,
            resolved_env=None,
            verdict=(
                "No connection key can be built from this address. Pass --platform for "
                "a bare host, and note that some platforms (e.g. bigquery) never get one."
            ),
        )
    claim = _stored_claim_row(graph, key.urn)
    snapshot = graph.get_platform_instance_snapshot([key.platform])
    entry = _snapshot_entry(snapshot, key)
    return Resolution(
        platform=key.platform,
        namespace=key.namespace,
        key=key.id,
        urn=key.urn,
        claim=claim,
        in_snapshot=entry is not None,
        resolved_instance=entry.get("instance") if entry else None,
        resolved_env=entry.get("env") if entry else None,
        verdict=_verdict(snapshot, entry, claim),
        server_normalizer_version=_normalizer_mismatch(snapshot),
    )


def _snapshot_entry(
    snapshot: Optional[PlatformInstanceSnapshot], key: ConnectionKey
) -> Optional[PlatformInstanceSnapshotEntry]:
    if not snapshot:
        return None
    for entry in snapshot.get("entries", []):
        if entry.get("platform") == key.platform and entry.get("key") == key.id:
            return entry
    return None


def _verdict(
    snapshot: Optional[PlatformInstanceSnapshot],
    entry: Optional[PlatformInstanceSnapshotEntry],
    claim: Optional[ClaimRow],
) -> str:
    if snapshot is None:
        return "This DataHub does not serve the platform instance registry."
    if entry is not None:
        instance = entry.get("instance")
        target = f"instance {instance!r}" if instance else "no platform instance"
        return (
            f"Consumers resolve this address to {target} (env {entry.get('env')}), "
            "unless their own config maps it."
        )
    if claim is not None and claim.conflicted:
        return (
            "Recipes ingest this server with different platform instances, so "
            "consumers do not resolve it and build URNs as they would without the "
            "registry. Give every recipe the same platform_instance, or pin the server "
            "with a manual claim. See https://docs.datahub.com/docs/platform-instances/"
        )
    if claim is not None and claim.deleted:
        return (
            "The claim is soft-deleted: consumers ignore it and connectors do not "
            "recreate it. Hard-delete it to let the next run claim the address again."
        )
    if claim is not None and claim.alias_of:
        return (
            f"This address is an alias of {claim.alias_of}, which resolves to nothing: "
            "that claim is missing or soft-deleted, recipes disagree on its platform "
            "instance, or GMS has not refreshed its claim cache yet."
        )
    if claim is not None:
        return (
            "The claim is stored but not in the snapshot yet: GMS refreshes its claim "
            "cache periodically. Check again shortly."
        )
    return (
        "No connector has claimed this address, so consumers leave its platform "
        "instance unset. If a connector ingests this server under another address, "
        "compare with `datahub platform-instance list`."
    )


@click.group("platform-instance")
def platform_instance() -> None:
    """Inspect the platform instance registry: which connector claimed which server."""


@platform_instance.command("list")
@click.option("--platform", help="Only claims for this platform, e.g. postgres.")
@click.option("--claimed-by", help="Only claims this pipeline name presents.")
@click.option(
    "--state",
    type=click.Choice(["ACTIVE", "RETIRED"], case_sensitive=False),
    help="Only claims in this state.",
)
@click.option(
    "--include-deleted",
    is_flag=True,
    help="Also list soft-deleted claims, which consumers ignore.",
)
@click.option(
    "--conflicted",
    is_flag=True,
    help="Only servers that recipes ingest with different platform instances, "
    "whether or not they still resolve.",
)
@click.option(
    "--format",
    "output_format",
    type=click.Choice(["text", "json"]),
    default="text",
)
@upgrade.check_upgrade
def list_command(
    platform: Optional[str],
    claimed_by: Optional[str],
    state: Optional[str],
    include_deleted: bool,
    conflicted: bool,
    output_format: str,
) -> None:
    """List the connections connectors claimed, with their instance and state."""
    graph = get_default_graph(ClientMode.CLI)
    rows = list_claims(
        graph,
        platform=platform,
        claimed_by=claimed_by,
        state=state,
        include_deleted=include_deleted,
        conflicted_only=conflicted,
    )
    if rows is None:
        click.secho(
            "This DataHub does not serve the platform instance registry.", fg="red"
        )
        raise SystemExit(1)
    if output_format == "json":
        click.echo(json.dumps([asdict(row) for row in rows], indent=2))
        return
    if not rows:
        click.echo("No claims found.")
        return
    for row in rows:
        _echo_claim(row)
        click.echo()


@platform_instance.command("resolve")
@click.argument("address")
@click.option(
    "--platform",
    help="DataHub platform of the address, e.g. postgres. Needed for a bare host.",
)
@click.option(
    "--format",
    "output_format",
    type=click.Choice(["text", "json"]),
    default="text",
)
@upgrade.check_upgrade
def resolve_command(address: str, platform: Optional[str], output_format: str) -> None:
    """Show the connection key for ADDRESS and the instance consumers resolve it to.

    ADDRESS is what the consumer sees: a host[:port], a URL, a JDBC URL or an
    OpenLineage namespace.
    """
    graph = get_default_graph(ClientMode.CLI)
    resolution = resolve_address(graph, address, platform)
    if output_format == "json":
        click.echo(json.dumps(asdict(resolution), indent=2))
    else:
        _echo_resolution(resolution)
    if resolution.key is None:
        raise SystemExit(1)


def _echo_claim(row: ClaimRow) -> None:
    state_color = "green" if row.state == "ACTIVE" else "yellow"
    deleted = click.style("  (soft-deleted)", fg="red") if row.deleted else ""
    click.echo(click.style(row.namespace, bold=True) + deleted)
    if row.alias_of:
        click.echo(f"  alias of      {row.alias_of}")
        click.echo(click.style(f"  {row.urn}", dim=True))
        return
    click.echo(f"  instance      {row.instance or '-'}   env {row.env or '-'}")
    click.echo(
        f"  state         {click.style(row.state, fg=state_color)}   origin {row.origin}"
    )
    click.echo(f"  claimed by    {', '.join(row.claimed_by) or '-'}")
    for pipeline, instance in sorted(row.conflicts.items()):
        click.echo(f"  conflict      {pipeline} uses {instance or 'no instance'}")
    if row.conflicted:
        click.secho(
            "  not resolved  recipes disagree on the platform instance", fg="red"
        )
    elif row.disputed:
        click.secho(
            "  disputed      recipes disagree; the claim keeps resolving to "
            f"{row.instance or 'no instance'}",
            fg="yellow",
        )
    click.echo(f"  fingerprints  {', '.join(row.fingerprints) or '-'}")
    click.echo(click.style(f"  {row.urn}", dim=True))


def _echo_resolution(resolution: Resolution) -> None:
    if resolution.key is None:
        click.secho(resolution.verdict, fg="red")
        return
    click.echo(f"namespace  {resolution.namespace}")
    click.echo(f"key        {resolution.key}")
    click.echo()
    if resolution.claim is not None:
        _echo_claim(resolution.claim)
    else:
        click.echo("claim      none")
    click.echo()
    color = "green" if resolution.in_snapshot else "yellow"
    click.secho(resolution.verdict, fg=color)
    if resolution.server_normalizer_version is not None:
        click.secho(
            f"Warning: the server builds keys with normalizer version "
            f"{resolution.server_normalizer_version}, this CLI with {NORMALIZER_VERSION}, "
            "so the key above may not match. Use a CLI of the server's version.",
            fg="yellow",
        )


def _normalizer_mismatch(snapshot: Optional[PlatformInstanceSnapshot]) -> Optional[int]:
    version = snapshot.get("normalizerVersion") if snapshot else None
    return version if version is not None and version != NORMALIZER_VERSION else None


class ReleaseError(Exception):
    """A release that cannot be made; the message says why."""


def release_pipeline(
    graph: DataHubGraph, address: str, pipeline: str, platform: Optional[str]
) -> str:
    """Removes PIPELINE from the claim at ADDRESS. Returns what changed."""
    key = make_connection_key(address, platform)
    if key is None:
        # The address is not echoed: a JDBC URL may carry credentials.
        raise ReleaseError(
            "No connection key can be built from this address. Pass --platform for a "
            "bare host."
        )
    existing = graph.get_aspect(key.urn, DataPlatformConnectionInfoClass)
    if existing is None:
        raise ReleaseError(f"{key.namespace} has no claim.")
    before = _claim_row(key.urn, existing, deleted=False)
    if pipeline not in before.claimed_by and pipeline not in before.conflicts:
        listed = before.claimed_by + sorted(before.conflicts)
        raise ReleaseError(
            f"{pipeline} is not on the claim of {key.namespace}. Pipelines on it: "
            f"{', '.join(listed) or 'none'}."
        )
    try:
        released = release_pipeline_claim(graph, key.urn, pipeline)
    except OperationalError as e:
        raise ReleaseError(f"DataHub refused the release: {e}") from e
    if released is None:
        raise ReleaseError(f"{pipeline} left the claim of {key.namespace} meanwhile.")
    return _describe_release(
        pipeline, before, _claim_row(key.urn, released, deleted=False)
    )


def _describe_release(pipeline: str, before: ClaimRow, after: ClaimRow) -> str:
    role = "a conflict on" if pipeline in before.conflicts else "a claimant of"
    lines = [f"Removed {pipeline}, {role} {after.namespace}."]
    if after.state != before.state:
        lines.append(
            "No pipeline holds the claim any more, so it is retired; the next recipe "
            "that reaches the server with an instance claims it."
        )
    if after.disputed:
        others = ", ".join(
            f"{p} uses {i or 'no instance'}" for p, i in sorted(after.conflicts.items())
        )
        outcome = (
            "consumers do not resolve the server"
            if after.conflicted
            else f"the claim keeps resolving to {after.instance or 'no instance'}"
        )
        lines.append(
            f"Recipes still disagree on the platform instance ({others}); {outcome}."
        )
    elif before.conflicted:
        lines.append(
            "Recipes no longer disagree on the platform instance, so consumers resolve "
            "the server again."
        )
    elif before.disputed:
        lines.append("Recipes no longer disagree on the platform instance.")
    lines.append(
        f"If {pipeline} still runs and reaches this server, its next run adds it back."
    )
    return "\n".join(lines)


@platform_instance.command("release")
@click.argument("address")
@click.option(
    "--pipeline",
    required=True,
    help="Pipeline name to remove from the claim, as `list` shows it.",
)
@click.option(
    "--platform",
    help="DataHub platform of the address, e.g. postgres. Needed for a bare host.",
)
@upgrade.check_upgrade
def release_command(address: str, pipeline: str, platform: Optional[str]) -> None:
    """Remove a pipeline from the claim at ADDRESS.

    A recipe's own run does this when it stops ingesting a server. Use it for a recipe
    that was deleted without a last run: otherwise it stays on the claim, and if it
    disagreed on the platform instance, the server never resolves again.
    """
    graph = get_default_graph(ClientMode.CLI)
    try:
        message = release_pipeline(graph, address, pipeline, platform)
    except ReleaseError as e:
        click.secho(str(e), fg="red")
        raise SystemExit(1) from e
    click.echo(message)
    click.echo(
        "Consumers see the change once GMS refreshes its claim cache; check with "
        "`datahub platform-instance resolve`."
    )


class AliasError(Exception):
    """An alias that cannot be added or removed; the message says why."""


def _key_or_raise(address: str, platform: Optional[str]) -> ConnectionKey:
    key = make_connection_key(address, platform)
    if key is None:
        raise AliasError(
            f"No connection key can be built from {address!r}. Pass --platform for a "
            "bare host."
        )
    return key


def add_alias(
    graph: DataHubGraph, address: str, target: str, platform: Optional[str]
) -> str:
    """Makes ADDRESS resolve to whatever TARGET's claim resolves to. Returns what changed."""
    key = _key_or_raise(address, platform)
    target_key = _key_or_raise(target, platform or key.platform)
    if target_key.platform != key.platform:
        raise AliasError(
            f"{key.namespace} and {target_key.namespace} are different platforms."
        )
    if target_key.id == key.id:
        raise AliasError(f"Both addresses normalize to {key.namespace}.")

    target_info = graph.get_aspect(target_key.urn, DataPlatformConnectionInfoClass)
    if target_info is None:
        raise AliasError(
            f"{target_key.namespace} is not claimed. Name the address a connector "
            "claimed: see `datahub platform-instance list`."
        )
    if target_info.aliasOf:
        raise AliasError(
            f"{target_key.namespace} is itself an alias of {target_info.aliasOf}; "
            "name that connection instead."
        )
    target_status = graph.get_aspect(target_key.urn, StatusClass)
    if target_status is not None and target_status.removed:
        raise AliasError(f"The claim of {target_key.namespace} is soft-deleted.")

    existing, version = graph.get_aspect_with_version(
        key.urn, DataPlatformConnectionInfoClass
    )
    if existing is not None and not existing.aliasOf:
        raise AliasError(
            f"{key.namespace} is claimed in its own right, for "
            f"{_instance_id(existing.instance) or 'no instance'} by "
            f"{', '.join(existing.claimedBy) or existing.origin}. An alias cannot "
            "replace it."
        )
    status = graph.get_aspect(key.urn, StatusClass)
    restoring = status is not None and status.removed
    if existing is not None and existing.aliasOf == target_key.urn and not restoring:
        return f"{key.namespace} is already an alias of {target_key.namespace}."

    alias = DataPlatformConnectionInfoClass(
        platform=key.platform_urn,
        connectionNamespace=key.namespace,
        origin=DataPlatformConnectionClaimOriginClass.MANUAL,
        aliasOf=target_key.urn,
    )
    mcp = MetadataChangeProposalWrapper(entityUrn=key.urn, aspect=alias)
    # Refuses the write if a connector claimed the address since it was read above.
    mcp.headers = {"If-Version-Match": version}
    try:
        graph.emit_mcp(mcp, emit_mode=EmitMode.SYNC_PRIMARY)
        if restoring:
            graph.emit_mcp(
                MetadataChangeProposalWrapper(
                    entityUrn=key.urn, aspect=StatusClass(removed=False)
                ),
                emit_mode=EmitMode.SYNC_PRIMARY,
            )
    except OperationalError as e:
        raise AliasError(f"DataHub refused the alias: {e}") from e

    if existing is not None and existing.aliasOf != target_key.urn:
        return (
            f"{key.namespace} is now an alias of {target_key.namespace} "
            f"(was {existing.aliasOf})."
        )
    return f"{key.namespace} is now an alias of {target_key.namespace}."


def remove_alias(graph: DataHubGraph, address: str, platform: Optional[str]) -> str:
    key = _key_or_raise(address, platform)
    existing = graph.get_aspect(key.urn, DataPlatformConnectionInfoClass)
    if existing is None:
        raise AliasError(f"{key.namespace} has no claim.")
    if not existing.aliasOf:
        raise AliasError(
            f"{key.namespace} is a claim, not an alias; this command only removes aliases."
        )
    # Hard-deleted, so a connector that later reaches the server here can claim it anew.
    graph.hard_delete_entity(key.urn)
    return f"{key.namespace} is no longer an alias of {existing.aliasOf}."


@platform_instance.group("alias")
def alias() -> None:
    """Make another address of a claimed server resolve to that server's instance.

    For an address a consumer connects through but no recipe uses, such as a load
    balancer or a DNS alias. The alias follows the server's claim: rename the
    instance in the recipe and the alias resolves to the new one.
    """


@alias.command("add")
@click.argument("address")
@click.option(
    "--to",
    "target",
    required=True,
    help="An address of the claimed server, as `list` shows it or as a recipe uses it.",
)
@click.option(
    "--platform",
    help="DataHub platform of the addresses, e.g. postgres. Needed for bare hosts.",
)
@upgrade.check_upgrade
def alias_add_command(address: str, target: str, platform: Optional[str]) -> None:
    """Make ADDRESS an alias of the server claimed at --to."""
    _run_write(lambda graph: add_alias(graph, address, target, platform))


@alias.command("remove")
@click.argument("address")
@click.option(
    "--platform",
    help="DataHub platform of the address, e.g. postgres. Needed for a bare host.",
)
@upgrade.check_upgrade
def alias_remove_command(address: str, platform: Optional[str]) -> None:
    """Remove the alias at ADDRESS. Claims made by connectors are left alone."""
    _run_write(lambda graph: remove_alias(graph, address, platform))


def _run_write(action: Callable[[DataHubGraph], str]) -> None:
    graph = get_default_graph(ClientMode.CLI)
    try:
        message = action(graph)
    except (AliasError, ClaimError) as e:
        click.secho(str(e), fg="red")
        raise SystemExit(1) from e
    click.echo(message)
    click.echo(
        "Consumers see the change once GMS refreshes its claim cache; check with "
        "`datahub platform-instance resolve`."
    )


class ClaimError(Exception):
    """A manual claim that cannot be made or removed; the message says why."""


def _describe_instance(instance_urn: Optional[str]) -> str:
    return _instance_id(instance_urn) or "no instance"


def _manual_claim(
    key: ConnectionKey,
    instance_urn: Optional[str],
    env: Optional[str],
    existing: Optional[DataPlatformConnectionInfoClass],
) -> DataPlatformConnectionInfoClass:
    """The manual claim for INSTANCE_URN. The pipelines on a claim it replaces are kept:
    those that use INSTANCE_URN stay claimants and the others become conflicts. A manual
    claim resolves either way, but `unclaim` hands the claim back to those pipelines."""
    claimed_by: List[str] = []
    conflicts: List[DataPlatformConnectionConflictClass] = []
    fingerprints: List[str] = []
    if existing is not None:
        same_instance = existing.instance == instance_urn
        for holder in existing.claimedBy:
            if same_instance:
                claimed_by.append(holder)
            else:
                conflicts.append(
                    DataPlatformConnectionConflictClass(
                        pipeline=holder, instance=existing.instance
                    )
                )
        for conflict in existing.conflicts:
            if conflict.instance == instance_urn:
                claimed_by.append(conflict.pipeline)
            else:
                conflicts.append(conflict)
        if same_instance:
            fingerprints = list(existing.fingerprints)
            if env is None:
                env = existing.env
    return DataPlatformConnectionInfoClass(
        platform=key.platform_urn,
        connectionNamespace=key.namespace,
        instance=instance_urn,
        env=env,
        claimedBy=sorted(set(claimed_by)),
        conflicts=conflicts,
        origin=DataPlatformConnectionClaimOriginClass.MANUAL,
        state=DataPlatformConnectionClaimStateClass.ACTIVE,
        fingerprints=fingerprints,
        normalizerVersion=NORMALIZER_VERSION,
    )


def claim_server(
    graph: DataHubGraph,
    address: str,
    instance: Optional[str],
    env: Optional[str],
    platform: Optional[str],
) -> str:
    """Claims ADDRESS manually for INSTANCE (None: no instance). Returns what changed."""
    key = make_connection_key(address, platform)
    if key is None:
        # The address is not echoed: a JDBC URL may carry credentials.
        raise ClaimError(
            "No connection key can be built from this address. Pass --platform for a "
            "bare host."
        )
    instance_urn = (
        make_dataplatform_instance_urn(key.platform, instance) if instance else None
    )
    env = env.upper() if env else None
    existing, version = graph.get_aspect_with_version(
        key.urn, DataPlatformConnectionInfoClass
    )
    status = graph.get_aspect(key.urn, StatusClass)
    restoring = status is not None and status.removed
    if existing is not None:
        if existing.aliasOf:
            raise ClaimError(
                f"{key.namespace} is an alias of {existing.aliasOf}. Remove the alias "
                "first with `datahub platform-instance alias remove`."
            )
        manual = (
            existing.origin == DataPlatformConnectionClaimOriginClass.MANUAL
            and existing.state == DataPlatformConnectionClaimStateClass.ACTIVE
        )
        if manual:
            if existing.instance != instance_urn or (env and env != existing.env):
                # DataHub refuses to replace a manual claim with another one in place.
                raise ClaimError(
                    f"{key.namespace} already has a manual claim for "
                    f"{_describe_instance(existing.instance)} (env {existing.env}). Run "
                    "`datahub platform-instance unclaim` first."
                )
            if not restoring:
                return (
                    f"{key.namespace} already has a manual claim for "
                    f"{_describe_instance(instance_urn)}."
                )

    claim = _manual_claim(key, instance_urn, env, existing)
    mcp = MetadataChangeProposalWrapper(entityUrn=key.urn, aspect=claim)
    # Refuses the write if a recipe changed the claim since it was read above.
    mcp.headers = {"If-Version-Match": version}
    try:
        graph.emit_mcp(mcp, emit_mode=EmitMode.SYNC_PRIMARY)
        if restoring:
            graph.emit_mcp(
                MetadataChangeProposalWrapper(
                    entityUrn=key.urn, aspect=StatusClass(removed=False)
                ),
                emit_mode=EmitMode.SYNC_PRIMARY,
            )
    except OperationalError as e:
        raise ClaimError(f"DataHub refused the claim: {e}") from e

    lines = [
        f"{key.namespace} is now claimed manually for "
        f"{_describe_instance(instance_urn)}."
    ]
    if existing is not None and existing.origin != claim.origin:
        lines.append(
            f"It replaces the claim {', '.join(existing.claimedBy) or existing.origin} "
            f"made for {_describe_instance(existing.instance)}. Recipes can no longer "
            "change it; `unclaim` hands it back to them."
        )
    if claim.conflicts:
        others = ", ".join(
            f"{c.pipeline} uses {_describe_instance(c.instance)}"
            for c in claim.conflicts
        )
        lines.append(
            f"Recipes that use another instance: {others}. Consumers resolve the "
            "manual claim anyway."
        )
    return "\n".join(lines)


def unclaim_server(graph: DataHubGraph, address: str, platform: Optional[str]) -> str:
    """Removes the manual claim at ADDRESS. Returns what changed."""
    key = make_connection_key(address, platform)
    if key is None:
        raise ClaimError(
            "No connection key can be built from this address. Pass --platform for a "
            "bare host."
        )
    existing, version = graph.get_aspect_with_version(
        key.urn, DataPlatformConnectionInfoClass
    )
    if existing is None:
        raise ClaimError(f"{key.namespace} has no claim.")
    if existing.aliasOf:
        raise ClaimError(
            f"{key.namespace} is an alias; remove it with "
            "`datahub platform-instance alias remove`."
        )
    if existing.origin != DataPlatformConnectionClaimOriginClass.MANUAL:
        raise ClaimError(
            f"{key.namespace} is claimed by {', '.join(existing.claimedBy) or existing.origin}"
            ", not manually. Use `datahub platform-instance release` to take a pipeline "
            "off it."
        )
    # The claim cannot be lowered or retired in place: DataHub refuses a write that lowers
    # a claim's precedence, and a retired manual claim would block every recipe. So it is
    # deleted, and written back as the claim of the recipes that agree with it.
    graph.hard_delete_entity(key.urn)
    if not existing.claimedBy:
        aliases = [
            c.urn
            for c in graph.get_platform_instance_claims(include_soft_deleted=True) or []
            if c.info.aliasOf == key.urn
        ]
        lines = [
            f"Removed the manual claim of {key.namespace}. The next recipe that reaches "
            "the server with an instance claims it."
        ]
        if aliases:
            lines.append(
                f"{len(aliases)} alias(es) of it resolve to nothing until then."
            )
        return "\n".join(lines)

    handed_back = DataPlatformConnectionInfoClass(
        platform=existing.platform,
        connectionNamespace=existing.connectionNamespace,
        instance=existing.instance,
        env=existing.env,
        claimedBy=list(existing.claimedBy),
        conflicts=list(existing.conflicts),
        origin=DataPlatformConnectionClaimOriginClass.CONNECTOR,
        state=DataPlatformConnectionClaimStateClass.ACTIVE,
        fingerprints=list(existing.fingerprints),
        normalizerVersion=existing.normalizerVersion,
    )
    mcp = MetadataChangeProposalWrapper(entityUrn=key.urn, aspect=handed_back)
    # Only if no recipe claimed the address since it was deleted above.
    mcp.headers = {"If-Version-Match": "-1"}
    pipelines = ", ".join(existing.claimedBy)
    try:
        graph.emit_mcp(mcp, emit_mode=EmitMode.SYNC_PRIMARY)
    except OperationalError as e:
        raise ClaimError(
            f"Removed the manual claim of {key.namespace}, but DataHub refused to hand "
            f"it back to {pipelines}: {e}. Their next runs claim it again."
        ) from e
    lines = [
        f"Removed the manual claim of {key.namespace}. It is the claim of {pipelines} "
        f"again, for {_describe_instance(existing.instance)}."
    ]
    if is_conflicted(handed_back):
        others = ", ".join(
            f"{c.pipeline} uses {_describe_instance(c.instance)}"
            for c in handed_back.conflicts
        )
        lines.append(
            f"Recipes disagree on the platform instance ({others}), so consumers do not "
            "resolve the server until they agree."
        )
    return "\n".join(lines)


@platform_instance.command("claim")
@click.argument("address")
@click.option("--instance", help="Platform instance the server's datasets use.")
@click.option(
    "--no-instance",
    is_flag=True,
    help="State that the server's datasets have no platform instance.",
)
@click.option(
    "--env",
    help="Env for consumers whose env is only a default, e.g. PROD. Optional.",
)
@click.option(
    "--platform",
    help="DataHub platform of the address, e.g. postgres. Needed for a bare host.",
)
@upgrade.check_upgrade
def claim_command(
    address: str,
    instance: Optional[str],
    no_instance: bool,
    env: Optional[str],
    platform: Optional[str],
) -> None:
    """Claim the server at ADDRESS manually.

    A manual claim wins over what recipes claim and resolves even when recipes disagree
    on the instance. Use it for a server whose connector cannot reach DataHub, or one
    you know is right despite a conflict. `unclaim` removes it.
    """
    if bool(instance) == no_instance:
        raise click.UsageError("Pass exactly one of --instance or --no-instance.")
    _run_write(lambda graph: claim_server(graph, address, instance, env, platform))


@platform_instance.command("unclaim")
@click.argument("address")
@click.option(
    "--platform",
    help="DataHub platform of the address, e.g. postgres. Needed for a bare host.",
)
@upgrade.check_upgrade
def unclaim_command(address: str, platform: Optional[str]) -> None:
    """Remove the manual claim at ADDRESS.

    Recipes that use the claim's instance get it back as their own claim; recipes then
    manage it as usual. Claims made by recipes are left alone: see `release`.
    """
    _run_write(lambda graph: unclaim_server(graph, address, platform))
