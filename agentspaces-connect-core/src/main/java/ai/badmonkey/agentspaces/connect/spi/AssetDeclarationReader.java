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
package ai.badmonkey.agentspaces.connect.spi;

import java.util.Optional;

/**
 * Reads a connector's declaration from its class (srad/connector-binder.md §3.3), as {@code AgentDeclarationReader}
 * reads an agent's. The annotation reader is built in; {@code ConnectorBinder.registerDeclarationReader} adds others,
 * and {@code ServiceLoader} finds those a jar lists. The first reader in order that recognises a class declares it.
 */
public interface AssetDeclarationReader {

    /**
     * Reads one class.
     *
     * @param userClass the source's class (a proxy already unwrapped to the class it proxies)
     * @return the declaration, or empty when this reader does not recognise the class
     * @throws IllegalArgumentException when the reader recognises the class and its declaration is wrong, naming the method
     */
    Optional<AssetDeclaration> read(Class<?> userClass);

    /**
     * The reader's precedence among readers; lower first.
     *
     * @return the order, default 0
     */
    default int order() {
        return 0;
    }
}
