// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "metadata_store.hpp"

#include <ostream>
#include <string>

// Writes the daemon's metadata as JSON: per topic, its publishers, its
// subscribers (with their push-ring position), every entry with the ids of the
// subscribers referencing it, and the references whose subscriber is no longer
// registered ("orphan_refs"). An orphan reference is a leak: nothing will ever
// clear it, so the entry is never handed back to its publisher.
//
// A debugging aid for the consistency experiments, not part of the protocol.
// Takes global_mutex_ and every topic_rwsem shared, and each channel's mtx, so
// it waits for in-flight requests and briefly delays new ones.
void dump_metadata_json(const MetadataStore & store, std::ostream & out);

// Writes dump_metadata_json to `path` atomically (a temporary file renamed over
// it), so a reader that sees the file sees a complete dump. Returns false and
// leaves `path` untouched when the file cannot be written.
bool dump_metadata_to_file(const MetadataStore & store, const std::string & path);
