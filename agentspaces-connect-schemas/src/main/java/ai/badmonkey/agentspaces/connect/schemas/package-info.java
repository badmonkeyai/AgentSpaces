/*
 * Copyright 2026 Bad Monkey, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
/**
 * Schema card forms beyond the connector SDK's own (SPEC §6.1a, {@code REGISTRY.md} §5, srad/a2ui-remix.md §6.3.6):
 * {@link ai.badmonkey.agentspaces.connect.schemas.AvroForm}, {@link ai.badmonkey.agentspaces.connect.schemas.IcebergForm},
 * {@link ai.badmonkey.agentspaces.connect.schemas.CsvwForm}, {@link ai.badmonkey.agentspaces.connect.schemas.ParquetForm},
 * {@link ai.badmonkey.agentspaces.connect.schemas.TurtleForm} and {@link ai.badmonkey.agentspaces.connect.schemas.XsdForm},
 * each an {@link ai.badmonkey.agentspaces.connect.spi.SchemaForm} the SDK finds through {@link java.util.ServiceLoader}.
 */
package ai.badmonkey.agentspaces.connect.schemas;
