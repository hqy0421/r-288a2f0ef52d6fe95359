# Architecture and state transitions

## Identity layers

A display key such as `default/catalog` selects competing exports; it is not an identity. The local service identity is `(cluster_id, service_uid)`. Each mutation produces a higher export epoch, while each endpoint carries its own instance generation. This separation allows an operator to withdraw and recreate a display name without a delayed message reviving the old service or an old health lease certifying a new process.

## Delivery boundary

The producer writes the same serialized export record into one outbox per peer. Sequences are allocated independently because one consumer can be partitioned while another remains current. The consumer first persists an inbox row. Its contiguous acknowledgement stays unchanged until the row has updated the remote export view, created a decision revision, replaced the import and endpoint references, written a receipt and changed the inbox status within one SQLite transaction.

This order makes a receive-only success safe to retry. A producer that loses the HTTP response sends the same sequence and digest again. A different digest for an existing sequence is corruption and stops the stream. A sequence gap also stops the source, preventing an old contract from arriving after and overwriting a newer contract.

## Multi-source decisions

Peer priority and cluster ID give a deterministic first source. Other sources join only when their canonical port contract matches. Compatible endpoints with the same UID, address and instance generation are coalesced, while their source references remain separate. An incompatible reuse of an endpoint UID is rejected for that source. Every decision is stored as an immutable revision before the import head moves.

## Projection and cleanup

The import is a read model for a namespace/name key. `endpoint_sources` records which source service and export epoch keep each endpoint alive. A withdrawal updates the source record and recalculates the entire key. Deleting one source therefore preserves an endpoint used by another source, and deleting the final source removes the import. The receipt is part of the same transaction, so a visible withdrawal receipt always corresponds to the projected result.

## Probes

Every imported endpoint is expanded into one probe target per current port contract, so an `https` data port and an `http` admin port on the same endpoint get independent requests, results and leases. One unreachable port stores its own failure and cannot invalidate the results of the other ports. HTTP and HTTPS contracts issue a `GET /healthz` against the target port; TCP contracts have no HTTP probe and record an explicit skipped result.

A lease is identified by source cluster, service UID, endpoint UID, endpoint instance generation, port name and a fingerprint of the full port contract. The tuple is intentionally more specific than an address, and the export epoch is deliberately excluded: a new process, endpoint incarnation or changed port contract gets no health status until it is checked, while a port whose contract is unchanged keeps its valid lease across a new export epoch and a process restart. The fingerprint is computed from the canonical contract, so an empty protocol and its normalized `http` form are the same identity.

Probe rows are immutable history. When a contract changes, the old row no longer matches the current fingerprint, disappears from the live import view and remains queryable through the probe history endpoint. The audit treats an unexpired row without current ownership as an orphan and an unexpired row whose fingerprint no longer matches any projected port as a superseded lease, but never deletes either. Consumers expose the current results beside the imported endpoint in a per-port map.

## Migration

Schema version 1 recorded fixed imported rows without delivery logs, export epochs or source reference tables. Its executable writer is `cmd/legacy-fixture`. The upgrade groups the original rows by source service, creates epoch 1 source exports, reconciles each display key, projects endpoint ownership and records one receipt per source. Schema version 2 gains generation-bound probe leases in version 3, and version 4 binds those leases to a per-port contract fingerprint. The database cluster identity is retained throughout and prevents accidental attachment to another cluster process.
