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
package ai.badmonkey.agentspaces.spring;

import ai.badmonkey.agentspaces.agent.AgentSpaces;
import ai.badmonkey.agentspaces.api.space.Space;
import ai.badmonkey.agentspaces.connect.ConnectorBinder;
import ai.badmonkey.agentspaces.connect.AssetProvider;
import ai.badmonkey.agentspaces.connect.ConnectorRuntime;
import ai.badmonkey.agentspaces.connect.SchemaCards;
import ai.badmonkey.agentspaces.connect.DataSpaces;
import ai.badmonkey.agentspaces.connect.annotation.AssetSource;
import ai.badmonkey.agentspaces.identity.PeerIdentity;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;

import java.time.InstantSource;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Serves every {@link AssetSource} bean as a connector (srad/connector-binder.md §3.4, CB-S-01), when
 * {@code agentspaces.connectors.bind=true}: each bean is bound by {@link ConnectorBinder} and served by a
 * {@link ConnectorRuntime} in its group ({@code @AssetSource(group = ...)}, or the only group) over the group's data
 * space ({@code agentspaces.connectors.data-space}, default {@code data}). Off by default (CB-S-02), because a host
 * that builds its own runtimes, as Evolution's do, must not get a second one.
 */
@AutoConfiguration
@ConditionalOnClass(name = "ai.badmonkey.agentspaces.connect.ConnectorBinder")
@ConditionalOnProperty(prefix = "agentspaces.connectors", name = "bind", havingValue = "true")
public class AgentSpacesConnectorsAutoConfiguration {

    /**
     * The connectors of the application's {@link AssetSource} beans: found as each bean is initialised, started with
     * the context. Static, as a post-processor's factory is, so it builds before the beans it sees.
     *
     * @param properties the starter configuration
     * @param spaces     the fabric facade
     * @param identity   this peer's identity
     * @param clock      the time source
     * @return the connectors
     */
    @Bean
    public static DeclaredConnectors agentSpacesDeclaredConnectors(ObjectProvider<AgentSpacesProperties> properties, ObjectProvider<AgentSpaces> spaces,
                                                                    ObjectProvider<PeerIdentity> identity, ObjectProvider<InstantSource> clock) {
        return new DeclaredConnectors(properties::getObject, spaces::getObject, identity::getObject, clock::getObject);
    }

    /** The bound sources and their runtimes: started before the fleet sees this peer, closed first. */
    public static final class DeclaredConnectors implements BeanPostProcessor, SmartLifecycle {

        private final Supplier<AgentSpacesProperties> properties;
        private final Supplier<AgentSpaces> spaces;
        private final Supplier<PeerIdentity> identity;
        private final Supplier<InstantSource> clock;
        private final Map<String, Object> sources = new LinkedHashMap<>();
        private final List<ConnectorRuntime> runtimes = new ArrayList<>();
        /** srad/a2ui-remix.md D23 (§10.17): the schema cards of the sources' typed assets, a runtime per typed source. */
        private final List<ConnectorRuntime> schemaCards = new ArrayList<>();
        private volatile boolean running;

        DeclaredConnectors(Supplier<AgentSpacesProperties> properties, Supplier<AgentSpaces> spaces, Supplier<PeerIdentity> identity,
                           Supplier<InstantSource> clock) {
            this.properties = properties;
            this.spaces = spaces;
            this.identity = identity;
            this.clock = clock;
        }

        @Override
        public Object postProcessAfterInitialization(Object bean, String beanName) {
            if (source(bean.getClass()) != null) {
                synchronized (this) {
                    sources.put(beanName, bean);
                }
            }
            return bean;
        }

        /** The {@link AssetSource} of a class, or of the class a CGLIB proxy subclasses. */
        private static AssetSource source(Class<?> type) {
            for (Class<?> c = type; c != null && c != Object.class; c = c.getSuperclass()) {
                AssetSource s = c.getAnnotation(AssetSource.class);
                if (s != null) {
                    return s;
                }
                if (!c.getName().contains("$$")) {
                    return null;
                }
            }
            return null;
        }

        @Override
        public synchronized void start() {
            AgentSpacesProperties.Connectors settings = properties.get().getConnectors();
            for (Map.Entry<String, Object> e : sources.entrySet()) {
                AssetSource source = source(e.getValue().getClass());
                AgentSpaces.GroupContext group = group(e.getKey(), source.group());
                Space data = data(group, settings.getDataSpace(), source.name());
                AssetProvider provider = ConnectorBinder.bind(e.getValue());
                ConnectorRuntime runtime = new ConnectorRuntime(data, group.discovery(), identity.get(),
                        source.name(), provider, group.runtime().id(), clock.get(), settings.getRefresh());
                runtime.start();
                runtimes.add(runtime);
                // srad/a2ui-remix.md D23 (§10.17), as a platform connector host does: the schemas the source's typed assets
                // conform to are published and answered as schema cards by a runtime beside the source's, on the same
                // peer and data space, so a reader resolves the data card's conformsTo by query
                if (!SchemaCards.Source.of(provider).isEmpty()) {
                    ConnectorRuntime schemas = new ConnectorRuntime(data, group.discovery(), identity.get(), source.name() + "-schemas",
                            SchemaCards.Server.of((SchemaCards.Source) provider, settings.getRefresh().multipliedBy(3)),
                            group.runtime().id(), clock.get(), settings.getRefresh());
                    schemas.start();
                    schemaCards.add(schemas);
                }
            }
            running = true;
        }

        private AgentSpaces.GroupContext group(String bean, String named) {
            AgentSpaces fabric = spaces.get();
            if (!named.isBlank()) {
                if (!fabric.groupNames().contains(named)) {
                    throw new IllegalStateException("the connector bean " + bean + " names the group " + named + ", which this peer has not joined");
                }
                return fabric.group(named);
            }
            if (fabric.groupNames().size() != 1) {
                throw new IllegalStateException("the connector bean " + bean + " names no group, and this peer joined " + fabric.groupNames()
                        + "; set @AssetSource(group = ...)");
            }
            return fabric.group(fabric.groupNames().iterator().next());
        }

        /** The group's data space: the configured one, else one replica opened here and owned by the group, shared by every source. */
        private Space data(AgentSpaces.GroupContext group, String name, String writer) {
            PeerIdentity me = identity.get();
            synchronized (group) {
                if (!group.spaceNames().contains(name)) {
                    group.space(name, DataSpaces.builder(group.runtime(), name, me, writer).build(), me.agent(writer));
                }
                return group.space(name);
            }
        }

        /** The running connectors, for tests and status. */
        public synchronized List<ConnectorRuntime> runtimes() {
            return List.copyOf(runtimes);
        }

        /** The runtimes that serve the typed sources' schema cards (D23), one per source with a typed asset. */
        public synchronized List<ConnectorRuntime> schemaCards() {
            return List.copyOf(schemaCards);
        }

        @Override
        public synchronized void stop() {
            for (ConnectorRuntime r : runtimes) {
                r.close();
            }
            runtimes.clear();
            for (ConnectorRuntime r : schemaCards) {
                r.close();
            }
            schemaCards.clear();
            running = false;
        }

        @Override
        public boolean isRunning() {
            return running;
        }

        @Override
        public int getPhase() {
            return Integer.MAX_VALUE - 1100;   // before AgentSpacesLifecycle (MAX - 1024): the cards are ready when the fleet sees the peer
        }
    }
}
