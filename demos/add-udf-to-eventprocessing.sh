#!/bin/bash

# Script to add a UDF jar to an EventProcessing instance
#
# This script creates a ConfigMap from the jar file and
# patches the EventProcessing instance to mount it in the
# backend container.

set -e

# Color codes for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Function to print colored messages
print_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

print_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Function to display usage
usage() {
    cat << EOF
Usage: $0 <namespace> <eventprocessing-name> <jar-file-path>

Arguments:
  namespace              Namespace where EventProcessing is running
  eventprocessing-name   Name of the EventProcessing instance to patch
  jar-file-path          Path to the UDF jar file

Example:
  $0 event-automation my-event-processing ./target/flink-udfs-0.0.1.jar

EOF
    exit 1
}

if [ $# -ne 3 ]; then
    print_error "Invalid number of arguments"
    usage
fi

NAMESPACE="$1"
EP_NAME="$2"
JAR_PATH="$3"

# Constants
CONFIGMAP_NAME="${EP_NAME}-flink-udfs"
VOLUME_NAME="${EP_NAME}-flink-udfs"
MOUNT_PATH="/opt/ibm/sp-backend/udfs"
CONTAINER_NAME="backend"

# Determine which CLI to use (oc or kubectl)
if command -v oc &> /dev/null; then
    CLI="oc"
    print_info "Using OpenShift CLI (oc)"
elif command -v kubectl &> /dev/null; then
    CLI="kubectl"
    print_info "Using Kubernetes CLI (kubectl)"
else
    print_error "Neither 'oc' nor 'kubectl' found in PATH"
    exit 1
fi

# Validate jar file exists
if [ ! -f "$JAR_PATH" ]; then
    print_error "Jar file not found: $JAR_PATH"
    exit 1
fi

# Get absolute path of jar file
JAR_ABS_PATH=$(cd "$(dirname "$JAR_PATH")" && pwd)/$(basename "$JAR_PATH")
JAR_FILENAME=$(basename "$JAR_PATH")

print_info "Jar file: $JAR_ABS_PATH"

# Check if namespace exists
if ! $CLI get namespace "$NAMESPACE" &> /dev/null; then
    print_error "Namespace '$NAMESPACE' does not exist"
    exit 1
fi

# Check if EventProcessing instance exists
if ! $CLI get eventprocessing "$EP_NAME" -n "$NAMESPACE" &> /dev/null; then
    print_error "EventProcessing instance '$EP_NAME' not found in namespace '$NAMESPACE'"
    exit 1
fi

print_info "Found EventProcessing instance: $EP_NAME"

# Create or update ConfigMap from jar file (idempotent)
print_info "Creating/updating ConfigMap '$CONFIGMAP_NAME' from jar file..."
$CLI create configmap "$CONFIGMAP_NAME" \
    --from-file=udfs.jar="$JAR_ABS_PATH" \
    -n "$NAMESPACE" \
    --dry-run=client -o yaml | \
    $CLI apply -f -

print_info "ConfigMap '$CONFIGMAP_NAME' created/updated successfully"

# Get current EventProcessing spec
print_info "Retrieving current EventProcessing configuration..."
CURRENT_SPEC=$($CLI get eventprocessing "$EP_NAME" -n "$NAMESPACE" -o json)

# Check if the volume already exists
VOLUME_EXISTS=$(echo "$CURRENT_SPEC" | jq -r --arg vol "$VOLUME_NAME" \
    '.spec.authoring.template.pod.spec.volumes // [] | map(select(.name == $vol)) | length')

# Check if the volumeMount already exists in backend container
MOUNT_EXISTS=$(echo "$CURRENT_SPEC" | jq -r --arg container "$CONTAINER_NAME" --arg vol "$VOLUME_NAME" \
    '.spec.authoring.template.pod.spec.containers // [] |
    map(select(.name == $container)) | .[0].volumeMounts // [] |
    map(select(.name == $vol)) | length')

# Prepare the patch operations
PATCH_OPS='[]'

# Add volume if it doesn't exist
if [ "$VOLUME_EXISTS" -eq 0 ]; then
    print_info "Adding volume '$VOLUME_NAME' to EventProcessing spec..."

    PATCH_OPS=$(echo "$PATCH_OPS" | jq '. + [{
        "op": "add",
        "path": "/spec/authoring/template/pod/spec/volumes/-",
        "value": {
            "name": "'"$VOLUME_NAME"'",
            "configMap": {
                "name": "'"$CONFIGMAP_NAME"'",
                "items": [{"key": "udfs.jar", "path": "udfs.jar"}]
            }
        }
    }]')
else
    print_warn "Volume '$VOLUME_NAME' already exists, skipping volume addition"
fi

# Add volumeMount if it doesn't exist
if [ "$MOUNT_EXISTS" -eq 0 ]; then
    print_info "Adding volumeMount '$VOLUME_NAME' to backend container..."

    # Find the backend container index
    BACKEND_INDEX=$(echo "$CURRENT_SPEC" | jq -r --arg container "$CONTAINER_NAME" \
        '.spec.authoring.template.pod.spec.containers |
        to_entries | map(select(.value.name == $container)) | .[0].key')

    if [ "$BACKEND_INDEX" = "null" ] || [ -z "$BACKEND_INDEX" ]; then
        print_error "Backend container '$CONTAINER_NAME' not found in EventProcessing spec"
        exit 1
    fi

    PATCH_OPS=$(echo "$PATCH_OPS" | jq --arg idx "$BACKEND_INDEX" '. + [{
        "op": "add",
        "path": "/spec/authoring/template/pod/spec/containers/'"$BACKEND_INDEX"'/volumeMounts/-",
        "value": {
            "name": "'"$VOLUME_NAME"'",
            "mountPath": "'"$MOUNT_PATH"'"
        }
    }]')
else
    print_warn "VolumeMount '$VOLUME_NAME' already exists in backend container, skipping mount addition"
fi

# Apply patches if there are any
PATCH_COUNT=$(echo "$PATCH_OPS" | jq 'length')

if [ "$PATCH_COUNT" -gt 0 ]; then
    print_info "Applying $PATCH_COUNT patch operation(s) to EventProcessing instance..."

    echo "$PATCH_OPS" | $CLI patch eventprocessing "$EP_NAME" -n "$NAMESPACE" \
        --type='json' \
        --patch-file=/dev/stdin

    print_info "EventProcessing instance patched successfully"
else
    print_info "No patches needed - volume and volumeMount already configured"
fi

# Verify the configuration
print_info "Verifying configuration..."
VERIFY_VOLUME=$($CLI get eventprocessing "$EP_NAME" -n "$NAMESPACE" -o json | \
    jq -r --arg vol "$VOLUME_NAME" \
    '.spec.authoring.template.pod.spec.volumes // [] | map(select(.name == $vol)) | length')

VERIFY_MOUNT=$($CLI get eventprocessing "$EP_NAME" -n "$NAMESPACE" -o json | \
    jq -r --arg container "$CONTAINER_NAME" --arg vol "$VOLUME_NAME" \
    '.spec.authoring.template.pod.spec.containers // [] |
    map(select(.name == $container)) | .[0].volumeMounts // [] |
    map(select(.name == $vol)) | length')

if [ "$VERIFY_VOLUME" -gt 0 ] && [ "$VERIFY_MOUNT" -gt 0 ]; then
    print_info "✓ Configuration verified successfully"
    echo ""
    print_info "Summary:"
    echo "  - ConfigMap: $CONFIGMAP_NAME"
    echo "  - Volume: $VOLUME_NAME"
    echo "  - Mount Path: $MOUNT_PATH"
    echo "  - Container: $CONTAINER_NAME"
    echo ""
else
    print_error "Configuration verification failed"
    exit 1
fi

