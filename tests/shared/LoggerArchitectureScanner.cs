using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Reflection;
using System.Reflection.Metadata;
using System.Reflection.PortableExecutable;

namespace Squirix.Testing;

/// <summary>
/// Metadata scan of an assembly for the explicit-logger rules: loggers reach their user only through required constructor or method
/// arguments, never through static state, optional or nullable parameters and members, or settable properties.
/// </summary>
/// <remarks>
/// The assembly is read with System.Reflection.Metadata and logger types are matched by full name, so the scan needs no reference to the
/// logging abstractions: ILogger, ILogger of T, ILoggerFactory, ILoggerProvider and every type declared in the scanned assembly that implements
/// one of them. All types are scanned, nested and non-public ones included, declared members only.
/// Compiler-generated types and members (closures, state machines, backing fields) are skipped: their nullability is not annotated and they only
/// mirror members that are scanned in their declared form. Typed event writers are exempt from the static-class parameter rule
/// because they are pure and take the logger as their first argument. Arrays and by-reference forms of a logger type count as logger types.
/// </remarks>
public static class LoggerArchitectureScanner
{
    private const string CompilerGeneratedAttributeName = "System.Runtime.CompilerServices.CompilerGeneratedAttribute";
    private const string GenericLoggerInterfaceName = "Microsoft.Extensions.Logging.ILogger`1";
    private const string LoggerFactoryInterfaceName = "Microsoft.Extensions.Logging.ILoggerFactory";
    private const string LoggerInterfaceName = "Microsoft.Extensions.Logging.ILogger";
    private const string LoggerMessageAttributeName = "Microsoft.Extensions.Logging.LoggerMessageAttribute";
    private const string LoggerProviderInterfaceName = "Microsoft.Extensions.Logging.ILoggerProvider";
    private const string NodeEvent = "Squirix.Server.Logging.LogEvent";
    private const string NodeFactory = "Squirix.Server.Logging.IServerLoggerFactory";
    private const string NodeGenericLogger = "Squirix.Server.Logging.IServerLogger`1";
    private const string NodeLogger = "Squirix.Server.Logging.IServerLogger";
    private const string NullableAttributeName = "System.Runtime.CompilerServices.NullableAttribute";
    private const string NullableContextAttributeName = "System.Runtime.CompilerServices.NullableContextAttribute";
    private const byte NullableFlag = 2;

    /// <summary>Runs all logger rules against one loaded assembly model and returns immutable findings.</summary>
    /// <param name="assemblyPath">Absolute path to the assembly under test.</param>
    /// <returns>The violations of each rule, in their original scan order.</returns>
    public static LoggerScanResult Scan(string assemblyPath)
    {
        using var model = AssemblyModel.Load(assemblyPath);
        return new LoggerScanResult([.. FindStaticLoggerMembers(model)], [.. FindStaticClassLoggerParameters(model)], [.. FindOptionalLoggers(model)]);
    }

    private static void FindLoggerParameters(AssemblyModel model, MethodDefinitionHandle methodHandle, string typeName, List<string> violations)
    {
        var method = model.Reader.GetMethodDefinition(methodHandle);
        var name = model.Reader.GetString(method.Name);
        if (IsGeneratedName(name) || model.HasAttribute(method.GetCustomAttributes(), CompilerGeneratedAttributeName) ||
            model.HasAttribute(method.GetCustomAttributes(), LoggerMessageAttributeName))
            return;

        var parameterTypes = method.DecodeSignature(model.Types, null).ParameterTypes;
        for (var index = 0; index < parameterTypes.Length; index++)
        {
            if (model.IsLogger(parameterTypes[index], true) && !(index == 0 && string.Equals(parameterTypes[index], NodeLogger, StringComparison.Ordinal) &&
                                                                 model.HasEventDescriptor(method.GetDeclaringType(), name)))
                violations.Add($"{typeName}.{name}: a static class must not take a parameter of type {parameterTypes[index]}.");
        }
    }

    private static void FindNullableField(AssemblyModel model, TypeDefinitionHandle typeHandle, FieldDefinitionHandle fieldHandle, string typeName, List<string> violations)
    {
        var field = model.Reader.GetFieldDefinition(fieldHandle);
        var name = model.Reader.GetString(field.Name);
        if (IsGeneratedName(name) || model.HasAttribute(field.GetCustomAttributes(), CompilerGeneratedAttributeName))
            return;

        if (model.IsLogger(field.DecodeSignature(model.Types, null), false) && model.IsNullable(field.GetCustomAttributes(), typeHandle, default))
            violations.Add($"{typeName}.{name}: a logger field must not be nullable.");
    }

    private static void FindNullableOrSettableProperty(
        AssemblyModel model,
        TypeDefinitionHandle typeHandle,
        PropertyDefinitionHandle propertyHandle,
        string typeName,
        List<string> violations)
    {
        var property = model.Reader.GetPropertyDefinition(propertyHandle);
        if (!model.IsLogger(property.DecodeSignature(model.Types, null).ReturnType, false))
            return;

        var name = model.Reader.GetString(property.Name);
        if (model.IsNullable(property.GetCustomAttributes(), typeHandle, default))
            violations.Add($"{typeName}.{name}: a logger property must not be nullable.");

        if (!property.GetAccessors().Setter.IsNil)
            violations.Add($"{typeName}.{name}: a logger property must not have a setter or init accessor.");
    }

    /// <summary>Finds optional or nullable logger parameters, nullable logger fields and properties, and logger properties with a setter or init accessor.</summary>
    /// <param name="model">The loaded assembly model.</param>
    /// <returns>One description per violation.</returns>
    private static List<string> FindOptionalLoggers(AssemblyModel model)
    {
        var violations = new List<string>();
        foreach (var typeHandle in model.Reader.TypeDefinitions)
        {
            if (model.IsCompilerGeneratedType(typeHandle))
                continue;

            var type = model.Reader.GetTypeDefinition(typeHandle);
            var typeName = model.NameOf(typeHandle);
            foreach (var methodHandle in type.GetMethods())
                FindOptionalParameters(model, typeHandle, methodHandle, typeName, violations);

            foreach (var fieldHandle in type.GetFields())
                FindNullableField(model, typeHandle, fieldHandle, typeName, violations);

            foreach (var propertyHandle in type.GetProperties())
                FindNullableOrSettableProperty(model, typeHandle, propertyHandle, typeName, violations);
        }

        return violations;
    }

    private static void FindOptionalParameters(AssemblyModel model, TypeDefinitionHandle typeHandle, MethodDefinitionHandle methodHandle, string typeName, List<string> violations)
    {
        var method = model.Reader.GetMethodDefinition(methodHandle);
        var methodName = model.Reader.GetString(method.Name);
        if (IsGeneratedName(methodName) || model.HasAttribute(method.GetCustomAttributes(), CompilerGeneratedAttributeName))
            return;

        var parameterTypes = method.DecodeSignature(model.Types, null).ParameterTypes;
        foreach (var parameterHandle in method.GetParameters())
        {
            var parameter = model.Reader.GetParameter(parameterHandle);
            var position = parameter.SequenceNumber - 1;
            if (position < 0 || position >= parameterTypes.Length || !model.IsLogger(parameterTypes[position], false))
                continue;

            var parameterName = model.Reader.GetString(parameter.Name);
            if ((parameter.Attributes & (ParameterAttributes.Optional | ParameterAttributes.HasDefault)) != ParameterAttributes.None)
                violations.Add($"{typeName}.{methodName}: logger parameter '{parameterName}' must not be optional.");

            if (model.IsNullable(parameter.GetCustomAttributes(), typeHandle, methodHandle))
                violations.Add($"{typeName}.{methodName}: logger parameter '{parameterName}' must not be nullable.");
        }
    }

    /// <summary>Finds every static class method that takes an ILogger outside the declared event writers.</summary>
    /// <param name="model">The loaded assembly model.</param>
    /// <returns>One description per violation.</returns>
    private static List<string> FindStaticClassLoggerParameters(AssemblyModel model)
    {
        var violations = new List<string>();
        foreach (var typeHandle in model.Reader.TypeDefinitions)
        {
            if (!IsStaticClass(model.Reader.GetTypeDefinition(typeHandle)) || model.IsCompilerGeneratedType(typeHandle))
                continue;

            var typeName = model.NameOf(typeHandle);
            foreach (var methodHandle in model.Reader.GetTypeDefinition(typeHandle).GetMethods())
                FindLoggerParameters(model, methodHandle, typeName, violations);
        }

        return violations;
    }

    private static void FindStaticField(AssemblyModel model, FieldDefinitionHandle fieldHandle, string typeName, List<string> violations)
    {
        var field = model.Reader.GetFieldDefinition(fieldHandle);
        var name = model.Reader.GetString(field.Name);
        if ((field.Attributes & FieldAttributes.Static) != FieldAttributes.Static || IsGeneratedName(name) ||
            model.HasAttribute(field.GetCustomAttributes(), CompilerGeneratedAttributeName))
            return;

        if (model.IsLogger(field.DecodeSignature(model.Types, null), false))
            violations.Add($"{typeName}.{name}: a static field must not hold a logger.");
    }

    /// <summary>Finds every static member that holds or returns a logger type.</summary>
    /// <param name="model">The loaded assembly model.</param>
    /// <returns>One description per violation.</returns>
    private static List<string> FindStaticLoggerMembers(AssemblyModel model)
    {
        var violations = new List<string>();
        foreach (var typeHandle in model.Reader.TypeDefinitions)
        {
            if (model.IsCompilerGeneratedType(typeHandle))
                continue;

            var type = model.Reader.GetTypeDefinition(typeHandle);
            var typeName = model.NameOf(typeHandle);
            foreach (var fieldHandle in type.GetFields())
                FindStaticField(model, fieldHandle, typeName, violations);

            foreach (var propertyHandle in type.GetProperties())
                FindStaticProperty(model, propertyHandle, typeName, violations);

            foreach (var methodHandle in type.GetMethods())
                FindStaticMethod(model, methodHandle, typeName, violations);
        }

        return violations;
    }

    private static void FindStaticMethod(AssemblyModel model, MethodDefinitionHandle methodHandle, string typeName, List<string> violations)
    {
        var method = model.Reader.GetMethodDefinition(methodHandle);
        var name = model.Reader.GetString(method.Name);
        if ((method.Attributes & MethodAttributes.Static) != MethodAttributes.Static || IsGeneratedName(name) ||
            model.HasAttribute(method.GetCustomAttributes(), CompilerGeneratedAttributeName))
            return;

        if (model.IsLogger(method.DecodeSignature(model.Types, null).ReturnType, false))
            violations.Add($"{typeName}.{name}: a static method must not return a logger.");
    }

    private static void FindStaticProperty(AssemblyModel model, PropertyDefinitionHandle propertyHandle, string typeName, List<string> violations)
    {
        var property = model.Reader.GetPropertyDefinition(propertyHandle);
        var accessors = property.GetAccessors();
        var accessor = accessors.Getter.IsNil ? accessors.Setter : accessors.Getter;
        if (accessor.IsNil || (model.Reader.GetMethodDefinition(accessor).Attributes & MethodAttributes.Static) != MethodAttributes.Static)
            return;

        if (model.IsLogger(property.DecodeSignature(model.Types, null).ReturnType, false))
            violations.Add($"{typeName}.{model.Reader.GetString(property.Name)}: a static property must not hold a logger.");
    }

    private static bool IsGeneratedName(string name) => name.Contains('<', StringComparison.Ordinal);

    private static bool IsStaticClass(TypeDefinition type)
    {
        const TypeAttributes staticClass = TypeAttributes.Abstract | TypeAttributes.Sealed;
        return (type.Attributes & staticClass) == staticClass && (type.Attributes & TypeAttributes.Interface) != TypeAttributes.Interface;
    }

    private sealed class AssemblyModel : IDisposable
    {
        private readonly Dictionary<string, bool> _implementers;
        private readonly PEReader _peReader;

        private AssemblyModel(PEReader peReader)
        {
            _peReader = peReader;
            _implementers = [with(StringComparer.Ordinal)];
            Reader = peReader.GetMetadataReader();
            Types = new LoggerTypeProvider(this);
            CollectImplementers();
        }

        internal MetadataReader Reader { get; }

        internal LoggerTypeProvider Types { get; }

        public void Dispose() => _peReader.Dispose();

        internal static AssemblyModel Load(string assemblyPath)
        {
            ArgumentException.ThrowIfNullOrEmpty(assemblyPath);

            var peReader = new PEReader(File.OpenRead(assemblyPath));
            if (peReader.HasMetadata)
                return new AssemblyModel(peReader);

            peReader.Dispose();
            throw new InvalidOperationException($"Could not load metadata from '{assemblyPath}'.");
        }

        internal bool HasAttribute(CustomAttributeHandleCollection attributes, string attributeFullName)
        {
            foreach (var handle in attributes)
            {
                if (string.Equals(AttributeName(Reader.GetCustomAttribute(handle)), attributeFullName, StringComparison.Ordinal))
                    return true;
            }

            return false;
        }

        internal bool HasEventDescriptor(TypeDefinitionHandle owner, string method)
        {
            var fieldName = method + "Event";
            var offset = 1;
            while (offset < method.Length && char.IsLower(method[offset]))
                offset++;
            var unqualifiedFieldName = method[offset..] + "Event";

            foreach (var nested in Reader.GetTypeDefinition(owner).GetNestedTypes())
            {
                var type = Reader.GetTypeDefinition(nested);
                foreach (var handle in type.GetFields())
                {
                    var field = Reader.GetFieldDefinition(handle);
                    const FieldAttributes descriptor = FieldAttributes.Static | FieldAttributes.InitOnly;
                    if ((field.Attributes & descriptor) == descriptor &&
                        (Reader.StringComparer.Equals(field.Name, fieldName) || Reader.StringComparer.Equals(field.Name, unqualifiedFieldName)) && string.Equals(
                            field.DecodeSignature(Types, null),
                            NodeEvent,
                            StringComparison.Ordinal))
                        return true;
                }
            }

            return false;
        }

        internal bool IsCompilerGeneratedType(TypeDefinitionHandle handle)
        {
            for (var current = handle; !current.IsNil; current = Reader.GetTypeDefinition(current).GetDeclaringType())
            {
                var type = Reader.GetTypeDefinition(current);
                if (IsGeneratedName(Reader.GetString(type.Name)) || HasAttribute(type.GetCustomAttributes(), CompilerGeneratedAttributeName))
                    return true;
            }

            return false;
        }

        internal bool IsLogger(string typeName, bool instanceOnly)
        {
            var isInstanceLogger = TryGetInterfaceKind(typeName, out var isInterfaceInstanceLogger)
                ? isInterfaceInstanceLogger
                : _implementers.TryGetValue(typeName, out var implementsInstanceLogger) && implementsInstanceLogger;
            return isInstanceLogger || (!instanceOnly && (TryGetInterfaceKind(typeName, out _) || _implementers.ContainsKey(typeName)));
        }

        internal bool IsNullable(CustomAttributeHandleCollection ownAttributes, TypeDefinitionHandle typeHandle, MethodDefinitionHandle methodHandle)
        {
            if (TryReadNullableFlag(ownAttributes, NullableAttributeName, out var flag) || (!methodHandle.IsNil && TryReadNullableFlag(
                    Reader.GetMethodDefinition(methodHandle).GetCustomAttributes(),
                    NullableContextAttributeName,
                    out flag)))
                return flag == NullableFlag;

            for (var current = typeHandle; !current.IsNil; current = Reader.GetTypeDefinition(current).GetDeclaringType())
            {
                if (TryReadNullableFlag(Reader.GetTypeDefinition(current).GetCustomAttributes(), NullableContextAttributeName, out flag))
                    return flag == NullableFlag;
            }

            return false;
        }

        internal string NameOf(TypeDefinitionHandle handle)
        {
            var type = Reader.GetTypeDefinition(handle);
            var name = Reader.GetString(type.Name);
            var declaring = type.GetDeclaringType();
            if (!declaring.IsNil)
                return $"{NameOf(declaring)}/{name}";

            var typeNamespace = Reader.GetString(type.Namespace);
            return typeNamespace.Length == 0 ? name : $"{typeNamespace}.{name}";
        }

        internal string NameOf(TypeReferenceHandle handle)
        {
            var type = Reader.GetTypeReference(handle);
            var name = Reader.GetString(type.Name);
            var typeNamespace = Reader.GetString(type.Namespace);
            return typeNamespace.Length == 0 ? name : $"{typeNamespace}.{name}";
        }

        private static void AddDependent(Dictionary<string, List<string>> dependents, string parent, string child)
        {
            if (!dependents.TryGetValue(parent, out var children))
            {
                children = [];
                dependents.Add(parent, children);
            }

            children.Add(child);
        }

        private static bool TryGetInterfaceKind(string typeName, out bool isInstanceLogger)
        {
            isInstanceLogger = string.Equals(typeName, LoggerInterfaceName, StringComparison.Ordinal) ||
                               string.Equals(typeName, GenericLoggerInterfaceName, StringComparison.Ordinal) || string.Equals(typeName, NodeLogger, StringComparison.Ordinal) ||
                               string.Equals(typeName, NodeGenericLogger, StringComparison.Ordinal);
            return isInstanceLogger || string.Equals(typeName, LoggerFactoryInterfaceName, StringComparison.Ordinal) ||
                   string.Equals(typeName, LoggerProviderInterfaceName, StringComparison.Ordinal) || string.Equals(typeName, NodeFactory, StringComparison.Ordinal);
        }

        private string AttributeName(CustomAttribute attribute)
        {
            if (attribute.Constructor.Kind == HandleKind.MethodDefinition)
                return NameOf(Reader.GetMethodDefinition((MethodDefinitionHandle)attribute.Constructor).GetDeclaringType());

            if (attribute.Constructor.Kind != HandleKind.MemberReference)
                return string.Empty;

            var parent = Reader.GetMemberReference((MemberReferenceHandle)attribute.Constructor).Parent;
            return parent.Kind == HandleKind.TypeReference ? NameOf((TypeReferenceHandle)parent) : string.Empty;
        }

        private Dictionary<string, List<string>> CollectDependents()
        {
            Dictionary<string, List<string>> dependents = [with(StringComparer.Ordinal)];
            foreach (var typeHandle in Reader.TypeDefinitions)
            {
                var type = Reader.GetTypeDefinition(typeHandle);
                var name = NameOf(typeHandle);
                foreach (var interfaceHandle in type.GetInterfaceImplementations())
                    AddDependent(dependents, NameOfEntity(Reader.GetInterfaceImplementation(interfaceHandle).Interface), name);

                if (!type.BaseType.IsNil)
                    AddDependent(dependents, NameOfEntity(type.BaseType), name);
            }

            return dependents;
        }

        private void CollectImplementers()
        {
            var dependents = CollectDependents();
            var pending = new Queue<string>();
            pending.Enqueue(NodeLogger);
            pending.Enqueue(NodeGenericLogger);
            pending.Enqueue(NodeFactory);
            pending.Enqueue(LoggerInterfaceName);
            pending.Enqueue(GenericLoggerInterfaceName);
            pending.Enqueue(LoggerFactoryInterfaceName);
            pending.Enqueue(LoggerProviderInterfaceName);
            while (pending.TryDequeue(out var name))
            {
                if (!dependents.TryGetValue(name, out var children))
                    continue;

                var isInstanceLogger = IsLogger(name, true);
                for (var i = 0; i < children.Count; i++)
                {
                    var child = children[i];
                    if (_implementers.TryGetValue(child, out var existing) && (existing || !isInstanceLogger))
                        continue;

                    _implementers[child] = isInstanceLogger;
                    pending.Enqueue(child);
                }
            }
        }

        private string NameOfEntity(EntityHandle handle) => handle.Kind switch
        {
            HandleKind.TypeDefinition => NameOf((TypeDefinitionHandle)handle),
            HandleKind.TypeSpecification => Reader.GetTypeSpecification((TypeSpecificationHandle)handle).DecodeSignature(Types, null),
            HandleKind.TypeReference => NameOf((TypeReferenceHandle)handle),
            _ => string.Empty,
        };

        private bool TryReadNullableFlag(CustomAttributeHandleCollection attributes, string attributeFullName, out byte flag)
        {
            foreach (var handle in attributes)
            {
                var attribute = Reader.GetCustomAttribute(handle);
                if (!string.Equals(AttributeName(attribute), attributeFullName, StringComparison.Ordinal))
                    continue;

                var blob = Reader.GetBlobReader(attribute.Value);
                _ = blob.ReadUInt16();

                // A single-byte argument is followed only by the two-byte named-argument count; otherwise the first byte of the array is the top-level flag.
                if (blob.RemainingBytes != sizeof(byte) + sizeof(ushort) && blob.ReadInt32() == 0)
                    continue;

                flag = blob.ReadByte();
                return true;
            }

            flag = 0;
            return false;
        }
    }

    private sealed class LoggerTypeProvider : ISignatureTypeProvider<string, object?>
    {
        private readonly AssemblyModel _model;

        internal LoggerTypeProvider(AssemblyModel model)
        {
            _model = model;
        }

        public string GetArrayType(string elementType, ArrayShape shape) => elementType;

        public string GetByReferenceType(string elementType) => elementType;

        public string GetFunctionPointerType(MethodSignature<string> signature) => "fnptr";

        public string GetGenericInstantiation(string genericType, ImmutableArray<string> typeArguments) => genericType;

        public string GetGenericMethodParameter(object? genericContext, int index) => "!!";

        public string GetGenericTypeParameter(object? genericContext, int index) => "!";

        public string GetModifiedType(string modifier, string unmodifiedType, bool isRequired) => unmodifiedType;

        public string GetPinnedType(string elementType) => elementType;

        public string GetPointerType(string elementType) => elementType;

        public string GetPrimitiveType(PrimitiveTypeCode typeCode) => "primitive";

        public string GetSZArrayType(string elementType) => elementType;

        public string GetTypeFromDefinition(MetadataReader reader, TypeDefinitionHandle handle, byte rawTypeKind) => _model.NameOf(handle);

        public string GetTypeFromReference(MetadataReader reader, TypeReferenceHandle handle, byte rawTypeKind) => _model.NameOf(handle);

        public string GetTypeFromSpecification(MetadataReader reader, object? genericContext, TypeSpecificationHandle handle, byte rawTypeKind) =>
            reader.GetTypeSpecification(handle).DecodeSignature(this, genericContext);
    }
}
