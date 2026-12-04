//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.auth.codegen;

import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.compiler.PluginProtos;
import com.palantir.javapoet.AnnotationSpec;
import com.palantir.javapoet.ClassName;
import com.palantir.javapoet.FieldSpec;
import com.palantir.javapoet.JavaFile;
import com.palantir.javapoet.MethodSpec;
import com.palantir.javapoet.ParameterizedTypeName;
import com.palantir.javapoet.TypeSpec;

import javax.lang.model.element.Modifier;
import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;

import static io.deephaven.auth.codegen.CombinedAuthWiring.ALLOWED_BEFORE_AUTHENTICATION_FIELD;
import static io.deephaven.auth.codegen.CombinedAuthWiring.hasBooleanOption;

public class GenerateServiceAuthWiring {
    private static final String ON_CALL_STARTED = "onCallStarted";
    private static final String ON_MESSAGE_RECEIVED = "onMessageReceived";

    private record RemovedMethod(String service, String method, String requestType) {
    }

    // Hooks of methods removed from a service, generated as deprecated no-ops so that implementations which override
    // them keep compiling for a release.
    // TODO: remove after release 44, the first to omit NewSession and RefreshSessionToken (deephaven-core#9318).
    private static final List<RemovedMethod> REMOVED_METHODS = List.of(
            new RemovedMethod("SessionService", "NewSession", ".io.deephaven.proto.backplane.grpc.HandshakeRequest"),
            new RemovedMethod("SessionService", "RefreshSessionToken",
                    ".io.deephaven.proto.backplane.grpc.HandshakeRequest"));

    public static void generateForService(
            final String originalServicePackage,
            final PluginProtos.CodeGeneratorResponse.Builder response,
            final DescriptorProtos.ServiceDescriptorProto service,
            final Map<String, String> typeMap) throws IOException {
        final String packageName = "io.deephaven.auth.codegen.impl";
        final String serviceName = service.getName() + "AuthWiring";
        final ClassName resultInterface = ClassName.bestGuess(packageName + "." + serviceName);

        System.err.println("\tGenerating: " + packageName + "." + serviceName);

        // create a default implementation that is permissive
        final TypeSpec.Builder allowAllSpec = TypeSpec.classBuilder("AllowAll")
                .addModifiers(Modifier.PUBLIC, Modifier.STATIC)
                .addSuperinterface(resultInterface);
        visitAllMethods(service, typeMap, allowAllSpec, (methodName, method) -> {
            // default impl is to do nothing
        });

        // create a default implementation that is restrictive
        final TypeSpec.Builder denyAllSpec = TypeSpec.classBuilder("DenyAll")
                .addModifiers(Modifier.PUBLIC, Modifier.STATIC)
                .addSuperinterface(resultInterface);
        visitAllMethods(service, typeMap, denyAllSpec, (methodName, method) -> {
            method.addCode("ServiceAuthWiring.operationNotAllowed();\n");
        });

        // create a test implementation with runtime-injectable behavior
        final TypeSpec.Builder testImplSpec = TypeSpec.classBuilder("TestUseOnly")
                .addModifiers(Modifier.PUBLIC, Modifier.STATIC)
                .addSuperinterface(resultInterface)
                .addField(FieldSpec.builder(resultInterface, "delegate")
                        .addModifiers(Modifier.PUBLIC)
                        .build());

        visitAllMethods(service, typeMap, testImplSpec, (methodName, method) -> {
            method.addCode("if (delegate != null) {\n");
            if (methodName.startsWith(ON_CALL_STARTED)) {
                method.addCode("  delegate." + methodName + "(authContext);\n");
            } else {
                method.addCode("  delegate." + methodName + "(authContext, request);\n");
            }
            method.addCode("}\n");
        });

        // this is a default method on the service interface that binds auth hooks to the rpc handlers
        final ClassName superClass = ClassName.bestGuess(
                originalServicePackage + "." + service.getName() + "Grpc." + service.getName() + "ImplBase");
        final ClassName serviceDefinitionClass = ClassName.get("io.grpc", "ServerServiceDefinition");
        final MethodSpec.Builder interceptMethod = MethodSpec.methodBuilder("intercept")
                .returns(serviceDefinitionClass)
                .addModifiers(Modifier.PUBLIC, Modifier.DEFAULT)
                .addParameter(superClass, "delegate")
                .addCode("final $T service = delegate.bindService();\n", serviceDefinitionClass)
                .addCode("final $T.Builder serviceBuilder =\n", serviceDefinitionClass)
                .addCode("        $T.builder(service.getServiceDescriptor());\n", serviceDefinitionClass)
                .addCode("\n");

        final Set<String> allowedBeforeAuthenticationMethods = new HashSet<>();
        for (final DescriptorProtos.MethodDescriptorProto method : service.getMethodList()) {
            final String name = method.getName();
            final String startCB = method.getClientStreaming() ? "this::" + ON_CALL_STARTED + name : "null";
            final boolean allowedBeforeAuthentication =
                    hasBooleanOption(method.getOptions().getUnknownFields(), ALLOWED_BEFORE_AUTHENTICATION_FIELD);
            if (allowedBeforeAuthentication) {
                allowedBeforeAuthenticationMethods.add(name);
            }
            interceptMethod.addCode("serviceBuilder.addMethod(ServiceAuthWiring.intercept(\n")
                    .addCode("    service, $S, " + startCB + ", this::" + ON_MESSAGE_RECEIVED + name + ", $L));\n",
                            name, allowedBeforeAuthentication);
        }

        interceptMethod.addCode("\nreturn serviceBuilder.build();\n");
        interceptMethod.addJavadoc("Wrap the real implementation with authorization checks.\n\n");
        interceptMethod.addJavadoc("@param delegate the real service implementation\n");
        interceptMethod.addJavadoc("@return the wrapped service implementation\n");

        final ParameterizedTypeName superInterface = ParameterizedTypeName.get(
                ClassName.bestGuess("io.deephaven.auth.ServiceAuthWiring"), superClass);
        final TypeSpec.Builder typeSpec = TypeSpec.interfaceBuilder(serviceName)
                .addModifiers(Modifier.PUBLIC)
                .addSuperinterface(superInterface)
                .addMethod(interceptMethod.build());
        for (final RemovedMethod removed : REMOVED_METHODS) {
            if (removed.service().equals(service.getName())) {
                typeSpec.addMethod(removedMethodHook(removed, typeMap));
            }
        }
        visitAllMethods(service, typeMap, typeSpec, (methodName, method) -> {
            boolean hasRequest = false;

            method.addModifiers(Modifier.ABSTRACT);
            if (methodName.startsWith(ON_MESSAGE_RECEIVED)) {
                hasRequest = true;
                methodName = methodName.substring(ON_MESSAGE_RECEIVED.length());
                method.addJavadoc("Authorize a request to $L.\n\n", methodName);
            } else if (methodName.startsWith(ON_CALL_STARTED)) {
                methodName = methodName.substring(ON_CALL_STARTED.length());
                method.addJavadoc("Authorize a request to open a client-streaming rpc $L.\n\n", methodName);
            }

            if (allowedBeforeAuthenticationMethods.contains(methodName)) {
                method.addJavadoc("@param authContext the authentication context of the request, or null if the caller "
                        + "has not authenticated\n");
            } else {
                method.addJavadoc("@param authContext the authentication context of the request\n");
            }
            if (hasRequest) {
                method.addJavadoc("@param request the request to authorize\n");
            }
            method.addJavadoc("@throws io.grpc.StatusRuntimeException if the user is not authorized to invoke $L\n",
                    methodName);
        });

        typeSpec.addType(allowAllSpec.build());
        typeSpec.addType(denyAllSpec.build());
        typeSpec.addType(testImplSpec.build());

        typeSpec.addJavadoc("This interface provides type-safe authorization hooks for $L.\n",
                service.getName() + "Grpc");
        JavaFile javaFile = JavaFile.builder(packageName, typeSpec.build())
                .addFileComment("\n")
                .addFileComment("Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending\n")
                .addFileComment("\n")
                .addFileComment("------------------------------------------------------------------\n")
                .addFileComment("This class is generated by GenerateServiceAuthWiring. DO NOT EDIT!\n")
                .addFileComment("------------------------------------------------------------------\n")
                .build();

        final StringBuilder sb = new StringBuilder();
        javaFile.writeTo(sb);

        response.addFile(PluginProtos.CodeGeneratorResponse.File.newBuilder()
                .setName("io/deephaven/auth/codegen/impl/" + serviceName + ".java")
                .setContent(sb.toString())
                .build());
    }

    private static MethodSpec removedMethodHook(final RemovedMethod removed, final Map<String, String> typeMap) {
        final String realType = typeMap.get(removed.requestType());
        if (realType == null) {
            throw new IllegalStateException("Could not find type for: " + removed.requestType());
        }
        return MethodSpec.methodBuilder(ON_MESSAGE_RECEIVED + removed.method())
                .addModifiers(Modifier.PUBLIC, Modifier.DEFAULT)
                .addAnnotation(AnnotationSpec.builder(Deprecated.class).addMember("forRemoval", "true").build())
                .addParameter(ClassName.get("io.deephaven.auth", "AuthContext"), "authContext")
                .addParameter(ClassName.bestGuess(realType), "request")
                .addJavadoc("Never called; the $L has no $L RPC.\n\n", removed.service(), removed.method())
                .addJavadoc("@param authContext the authentication context of the request\n")
                .addJavadoc("@param request the request to authorize\n")
                .addJavadoc("@deprecated $L is no longer an RPC; implementations may remove their overrides\n",
                        removed.method())
                .build();
    }

    private static void visitAllMethods(
            DescriptorProtos.ServiceDescriptorProto service,
            Map<String, String> typeMap,
            TypeSpec.Builder typeSpec,
            BiConsumer<String, MethodSpec.Builder> visitor) {
        for (final DescriptorProtos.MethodDescriptorProto method : service.getMethodList()) {
            final String inputType = method.getInputType();
            final String realType = typeMap.get(inputType);
            if (realType == null) {
                System.err.println("Could not find type for: " + inputType);
                System.exit(-1);
            }

            if (method.getClientStreaming()) {
                final String methodName = ON_CALL_STARTED + method.getName();
                final MethodSpec.Builder methodSpec = MethodSpec.methodBuilder(methodName)
                        .addModifiers(Modifier.PUBLIC)
                        .addParameter(ClassName.get("io.deephaven.auth", "AuthContext"), "authContext");
                visitor.accept(methodName, methodSpec);
                typeSpec.addMethod(methodSpec.build());
            }
            final String methodName = ON_MESSAGE_RECEIVED + method.getName();
            final MethodSpec.Builder methodSpec = MethodSpec.methodBuilder(methodName)
                    .addModifiers(Modifier.PUBLIC)
                    .addParameter(ClassName.get("io.deephaven.auth", "AuthContext"), "authContext")
                    .addParameter(ClassName.bestGuess(realType), "request");
            visitor.accept(methodName, methodSpec);
            typeSpec.addMethod(methodSpec.build());
        }
    }
}
