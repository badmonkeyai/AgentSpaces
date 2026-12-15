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

import ai.badmonkey.agentspaces.connect.annotation.AssetOperation;
import ai.badmonkey.agentspaces.connect.annotation.AssetQuery;
import ai.badmonkey.agentspaces.connect.annotation.AssetSource;
import ai.badmonkey.agentspaces.connect.annotation.Assets;
import ai.badmonkey.agentspaces.connect.annotation.Changes;
import ai.badmonkey.agentspaces.connect.annotation.InvocationId;
import ai.badmonkey.agentspaces.connect.annotation.Limit;
import ai.badmonkey.agentspaces.connect.annotation.Param;
import ai.badmonkey.agentspaces.connect.annotation.Params;
import ai.badmonkey.agentspaces.connect.annotation.Requester;

import java.lang.annotation.Annotation;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;

/**
 * The built-in reader: the annotations of {@code ai.badmonkey.agentspaces.connect.annotation} on a class and its
 * superclasses. A class without {@link AssetSource} is not recognised. Every argument of a declared method carries
 * exactly one of {@link Param}, {@link Params}, {@link Limit}, {@link InvocationId}, {@link Requester}; anything else is
 * refused with the method named.
 */
public final class AnnotationAssetReader implements AssetDeclarationReader {

    @Override
    public Optional<AssetDeclaration> read(Class<?> type) {
        AssetSource source = type.getAnnotation(AssetSource.class);
        if (source == null) {
            return Optional.empty();
        }
        AssetDeclaration.Source s = new AssetDeclaration.Source(source.name(), source.description(),
                duration(source.freshness(), "@AssetSource freshness of " + type.getName()),
                duration(source.ttl(), "@AssetSource ttl of " + type.getName()));
        List<AssetDeclaration.Query> queries = new ArrayList<>();
        List<AssetDeclaration.Operation> operations = new ArrayList<>();
        Method assets = null;
        Method changes = null;
        for (Method m : methods(type)) {
            AssetQuery q = m.getAnnotation(AssetQuery.class);
            AssetOperation o = m.getAnnotation(AssetOperation.class);
            boolean a = m.isAnnotationPresent(Assets.class);
            boolean c = m.isAnnotationPresent(Changes.class);
            int marks = (q != null ? 1 : 0) + (o != null ? 1 : 0) + (a ? 1 : 0) + (c ? 1 : 0);
            if (marks == 0) {
                continue;
            }
            if (marks > 1) {
                throw new IllegalArgumentException(where(m) + " carries more than one of @AssetQuery, @AssetOperation, @Assets, @Changes");
            }
            if (Modifier.isStatic(m.getModifiers())) {
                throw new IllegalArgumentException(where(m) + " is static; a declared method belongs to the source instance");
            }
            if (q != null) {
                queries.add(new AssetDeclaration.Query(m, q.name(), q.description(), q.shape(), q.uri(),
                        q.freshness().isBlank() ? null : duration(q.freshness(), "@AssetQuery freshness of " + where(m)), q.maxRows(), parameters(m),
                        q.typed(), q.schema(), q.key()));
            } else if (o != null) {
                operations.add(new AssetDeclaration.Operation(m, o.asset(), o.name(), o.description(), o.effects(), o.hitl(), parameters(m)));
            } else if (a) {
                if (assets != null) {
                    throw new IllegalArgumentException(where(m) + ": a source has one @Assets method; " + where(assets) + " is another");
                }
                if (m.getParameterCount() != 0) {
                    throw new IllegalArgumentException(where(m) + ": an @Assets method takes no arguments");
                }
                assets = m;
            } else {
                if (changes != null) {
                    throw new IllegalArgumentException(where(m) + ": a source has one @Changes method; " + where(changes) + " is another");
                }
                if (m.getParameterCount() != 1 || !java.util.function.Consumer.class.isAssignableFrom(m.getParameterTypes()[0])
                        || !AutoCloseable.class.isAssignableFrom(m.getReturnType())) {
                    throw new IllegalArgumentException(where(m) + ": a @Changes method takes a Consumer<MaterializingAssetProvider.Change> and returns an AutoCloseable");
                }
                changes = m;
            }
        }
        return Optional.of(new AssetDeclaration(s, queries, operations, assets, changes));
    }

    /** The class's declared methods and its superclasses', in a stable order, an override read once. */
    private static List<Method> methods(Class<?> type) {
        List<Method> out = new ArrayList<>();
        java.util.Set<String> seen = new java.util.HashSet<>();
        for (Class<?> c = type; c != null && c != Object.class; c = c.getSuperclass()) {
            Method[] declared = c.getDeclaredMethods();
            java.util.Arrays.sort(declared, Comparator.comparing(Method::getName).thenComparing(Method::toGenericString));
            for (Method m : declared) {
                if (m.isBridge() || m.isSynthetic()) {
                    continue;
                }
                if (seen.add(m.getName() + java.util.Arrays.toString(m.getParameterTypes()))) {
                    out.add(m);
                }
            }
        }
        return out;
    }

    private static List<AssetDeclaration.Parameter> parameters(Method m) {
        List<AssetDeclaration.Parameter> out = new ArrayList<>();
        Annotation[][] marks = m.getParameterAnnotations();
        Type[] types = m.getGenericParameterTypes();
        for (int i = 0; i < types.length; i++) {
            AssetDeclaration.Parameter p = null;
            int count = 0;
            for (Annotation a : marks[i]) {
                AssetDeclaration.Parameter found = switch (a) {
                    case Param param -> new AssetDeclaration.Parameter(AssetDeclaration.Kind.PARAM, param.value(),
                            param.required() && !isOptional(types[i]), types[i]);
                    case Params ignored -> new AssetDeclaration.Parameter(AssetDeclaration.Kind.PARAMS, "", false, types[i]);
                    case Limit ignored -> new AssetDeclaration.Parameter(AssetDeclaration.Kind.LIMIT, "", false, types[i]);
                    case InvocationId ignored -> new AssetDeclaration.Parameter(AssetDeclaration.Kind.INVOCATION_ID, "", false, types[i]);
                    case Requester ignored -> new AssetDeclaration.Parameter(AssetDeclaration.Kind.REQUESTER, "", false, types[i]);
                    default -> null;
                };
                if (found != null) {
                    p = found;
                    count++;
                }
            }
            if (count != 1) {
                throw new IllegalArgumentException(where(m) + ": argument " + (i + 1) + " needs exactly one of @Param, @Params, @Limit, @InvocationId, @Requester");
            }
            out.add(p);
        }
        return out;
    }

    private static boolean isOptional(Type t) {
        return t == Optional.class || t instanceof ParameterizedType p && p.getRawType() == Optional.class;
    }

    private static Duration duration(String text, String what) {
        try {
            return Duration.parse(text);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException(what + " is not an ISO-8601 duration: " + text);
        }
    }

    static String where(Method m) {
        return m.getDeclaringClass().getSimpleName() + "." + m.getName();
    }
}
