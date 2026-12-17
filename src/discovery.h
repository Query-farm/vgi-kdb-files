#pragma once

#include <filesystem>
#include <vgi/catalog.h>
#include <vgi/types.h>

namespace kdb {
std::filesystem::path scan_path(const std::string& path);
void describe_catalog(vgi::CatalogModel& catalog);
void describe_sample(vgi::CatalogTable& table);
void describe_scan(vgi::FunctionMetadata& metadata);
vgi::FunctionMetadata copy_metadata();
} // namespace kdb
