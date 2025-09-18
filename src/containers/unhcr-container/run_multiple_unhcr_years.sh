#!/bin/bash

# Script to run UNHCR containers for different year ranges
# Each container will handle a specific year range
set -a
source ../../.env
set +a

echo "🚀 Starting UNHCR data collection for multiple years..."

# Your registry credentials (same for all containers)

# Define your year ranges (you can modify these)
# Format: "container-name start-year end-year"
YEAR_RANGES=(
    "unhcr-1990-1995 1990 1995"
    "unhcr-1996-2001 1996 2001"
    "unhcr-2002-2007 2002 2007"
    "unhcr-2008-2013 2008 2013"
    "unhcr-2014-2019 2014 2019"
    "unhcr-2020-2023 2020 2023"
)

# Array to store container names for cleanup
CREATED_CONTAINERS=()

# Loop through each year range and create containers
for range in "${YEAR_RANGES[@]}"; do
    # Split the range into parts
    read -r container_name start_year end_year <<< "$range"

    echo "📊 Creating container: $container_name (Years $start_year-$end_year)"

    az container create \
        --resource-group war-economy-rg \
        --name $container_name \
        --image elliottregistry.azurecr.io/unhcr-scraper:v1 \
        --registry-login-server elliottregistry.azurecr.io \
        --registry-username elliottregistry \
        --registry-password "$AZURE_REGISTRY_PASSWORD" \
        --environment-variables-file ../../.env \
        --environment-variables START_YEAR=$start_year END_YEAR=$end_year \
        --restart-policy Never \
        --os-type Linux \
        --cpu 1 \
        --memory 2

    if [ $? -eq 0 ]; then
        echo "✅ $container_name created successfully!"
        CREATED_CONTAINERS+=($container_name)
    else
        echo "❌ Failed to create $container_name"
    fi

    echo "---"
done

echo "🎉 All containers have been created!"
echo "⏳ Waiting for all containers to complete..."

# Wait for all containers to complete
for container in "${CREATED_CONTAINERS[@]}"; do
    echo "⌛ Waiting for $container to complete..."

    while true; do
        status=$(az container show --resource-group war-economy-rg --name $container --query "instanceView.state" --output tsv 2>/dev/null)

        if [ "$status" == "Succeeded" ] || [ "$status" == "Failed" ] || [ "$status" == "Terminated" ]; then
            echo "✅ $container completed with status: $status"
            break
        else
            echo "⏳ $container status: $status (waiting 30 seconds...)"
            sleep 30
        fi
    done
done

echo ""
echo "🧹 Cleaning up completed containers..."

# Clean up all created containers
for container in "${CREATED_CONTAINERS[@]}"; do
    echo "🗑️ Deleting container: $container"
    az container delete --resource-group war-economy-rg --name $container --yes

    if [ $? -eq 0 ]; then
        echo "✅ $container deleted successfully"
    else
        echo "❌ Failed to delete $container"
    fi
done

echo ""
echo "✨ All done! Data collected and containers cleaned up!"
echo ""
echo "📊 Your data should now be in Azure Blob Storage in the 'unhcr-data' container"
echo "🔍 Check your data:"
echo "az storage blob list --account-name wareconomydata --container-name unhcr-data --output table"