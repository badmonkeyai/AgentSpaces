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
package ai.badmonkey.agentspaces.connect;

import ai.badmonkey.agentspaces.connect.spi.AnnotationAssetReader;
import ai.badmonkey.agentspaces.connect.spi.AssetDeclaration;
import ai.badmonkey.agentspaces.connect.spi.AssetDeclarationReader;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Turns a declared connector into an {@link AssetProvider} (srad/connector-binder.md §3.2), as {@code AgentBinder}
 * turns a declared agent into a bound one. The provider describes one AssetCard per declared asset with the
 * {@code access} keys a hand-written provider sets, checks each request against the declaration, and calls the
 * method or the descriptor's handler. It never publishes, holds a connection or touches the runtime: hand it to a
 * {@link ConnectorRuntime} (or a platform's host) as any provider.
 *
 * <pre>{@code
 * AssetProvider provider = ConnectorBinder.bind(new LedgerConnector(api));
 * ConnectorRuntime runtime = new ConnectorRuntime(..., provider, ...);
 * }</pre>
 */
public final class ConnectorBinder {

    /** The registered readers by class: the annotation reader, those {@code ServiceLoader} finds, and those registered. */
    private static final Map<Class<?>, AssetDeclarationReader> READERS = new ConcurrentHashMap<>();
    private static volatile boolean readersLoaded;

    private ConnectorBinder() {
    }

    /**
     * Binds a source with the readers in order (the annotations by default).
     *
     * @param source the declared connector
     * @return its provider; a {@link MaterializingAssetProvider} when it declares a change feed
     * @throws IllegalArgumentException when no reader recognises the source's class, or its declaration is wrong
     */
    public static AssetProvider bind(Object source) {
        Objects.requireNonNull(source, "source");
        return bind(source, declarationOf(source.getClass())
                .orElseThrow(() -> new IllegalArgumentException(source.getClass().getName()
                        + " declares no connector: annotate it @AssetSource, or register a reader that recognises it")));
    }

    /**
     * Binds a source with one reader.
     *
     * @param source the declared connector
     * @param reader the reader
     * @return its provider
     */
    public static AssetProvider bind(Object source, AssetDeclarationReader reader) {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(reader, "reader");
        return bind(source, reader.read(userClass(source.getClass()))
                .orElseThrow(() -> new IllegalArgumentException(reader.getClass().getName() + " does not recognise " + source.getClass().getName())));
    }

    /** Binds a source with a declaration already read. */
    public static AssetProvider bind(Object source, AssetDeclaration declaration) {
        DeclaredAssetProvider.Model model = DeclaredAssetProvider.model(source, declaration);
        return declaration.changes() == null ? new DeclaredAssetProvider(model) : new DeclaredAssetProvider.Materializing(model);
    }

    /**
     * Registers a reader for every binder in this JVM, replacing one of the same class; call before sources bind.
     *
     * @param reader the reader
     */
    public static void registerDeclarationReader(AssetDeclarationReader reader) {
        Objects.requireNonNull(reader, "reader");
        loadReaders();
        READERS.put(reader.getClass(), reader);
    }

    /** Removes a registered reader, for tests. */
    public static void unregisterDeclarationReader(Class<?> readerClass) {
        READERS.remove(readerClass);
    }

    /**
     * The declaration the first reader, in order, finds on a class.
     *
     * @param type the class
     * @return the declaration, or empty when no reader recognises it
     */
    public static Optional<AssetDeclaration> declarationOf(Class<?> type) {
        loadReaders();
        List<AssetDeclarationReader> ordered = new ArrayList<>(READERS.values());
        ordered.sort(Comparator.comparingInt(AssetDeclarationReader::order).thenComparing(r -> r.getClass().getName()));
        Class<?> user = userClass(type);
        for (AssetDeclarationReader reader : ordered) {
            Optional<AssetDeclaration> found = reader.read(user);
            if (found.isPresent()) {
                return found;
            }
        }
        return Optional.empty();
    }

    private static void loadReaders() {
        if (readersLoaded) {
            return;
        }
        synchronized (READERS) {
            if (readersLoaded) {
                return;
            }
            READERS.putIfAbsent(AnnotationAssetReader.class, new AnnotationAssetReader());
            List<ClassLoader> loaders = new ArrayList<>();
            loaders.add(ConnectorBinder.class.getClassLoader());
            ClassLoader context = Thread.currentThread().getContextClassLoader();
            if (context != null && !loaders.contains(context)) {
                loaders.add(context);
            }
            for (ClassLoader loader : loaders) {
                try {
                    for (AssetDeclarationReader reader : java.util.ServiceLoader.load(AssetDeclarationReader.class, loader)) {
                        READERS.putIfAbsent(reader.getClass(), reader);
                    }
                } catch (java.util.ServiceConfigurationError e) {
                    System.getLogger(ConnectorBinder.class.getName()).log(System.Logger.Level.WARNING, "an asset declaration reader failed to load", e);
                }
            }
            readersLoaded = true;
        }
    }

    /** A proxy's user class: a CGLIB or ByteBuddy {@code $$} subclass reads as the class it proxies. */
    static Class<?> userClass(Class<?> type) {
        Class<?> c = type;
        while (c.getName().contains("$$") && c.getSuperclass() != null && c.getSuperclass() != Object.class) {
            c = c.getSuperclass();
        }
        return c;
    }
}
