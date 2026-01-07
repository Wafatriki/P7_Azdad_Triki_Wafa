#!/usr/bin/env pwsh
# ========================================
# SETUP COMPLETO
# ========================================

$AWS_REGION = "us-east-1"
$ACCOUNT_ID = aws sts get-caller-identity --query Account --output text
$BUCKET_NAME = "datalake-iot-traffic-$ACCOUNT_ID"
$ROLE_ARN = aws iam get-role --role-name LabRole --query 'Role.Arn' --output text

Write-Host "========================================" -ForegroundColor Cyan
Write-Host "PROYECTO IoT - SETUP" -ForegroundColor Cyan
Write-Host "========================================" -ForegroundColor Cyan
Write-Host "Cuenta: $ACCOUNT_ID | Region: $AWS_REGION | Bucket: $BUCKET_NAME"
Write-Host ""

# ========================================
# S3 BUCKET
# ========================================
Write-Host "1. S3 Bucket..." -ForegroundColor Yellow
aws s3 mb "s3://$BUCKET_NAME" --region $AWS_REGION 2>&1 | Out-Null
aws s3api put-object --bucket $BUCKET_NAME --key "raw/" 2>&1 | Out-Null
aws s3api put-object --bucket $BUCKET_NAME --key "raw/traffic_data/" 2>&1 | Out-Null
aws s3api put-object --bucket $BUCKET_NAME --key "processed/" 2>&1 | Out-Null
aws s3api put-object --bucket $BUCKET_NAME --key "processed/daily/" 2>&1 | Out-Null
aws s3api put-object --bucket $BUCKET_NAME --key "processed/monthly/" 2>&1 | Out-Null
aws s3api put-object --bucket $BUCKET_NAME --key "errors/" 2>&1 | Out-Null
aws s3api put-object --bucket $BUCKET_NAME --key "scripts/" 2>&1 | Out-Null
Write-Host "   OK" -ForegroundColor Green

# ========================================
# KINESIS STREAM
# ========================================
Write-Host "2. Kinesis Stream..." -ForegroundColor Yellow
aws kinesis create-stream `
    --stream-name iot-traffic-stream `
    --shard-count 1 `
    --region $AWS_REGION 2>&1 | Out-Null
Start-Sleep -Seconds 5
Write-Host "   OK" -ForegroundColor Green

# ========================================
# LAMBDA FUNCTION
# ========================================
Write-Host "3. Lambda Function..." -ForegroundColor Yellow
Compress-Archive -Path "procesar_lambda.py" -DestinationPath "lambda_function.zip" -Force 2>&1 | Out-Null

aws lambda create-function `
    --function-name iot-traffic-lambda `
    --runtime python3.12 `
    --role $ROLE_ARN `
    --handler procesar_lambda.lambda_handler `
    --zip-file fileb://lambda_function.zip `
    --timeout 60 `
    --memory-size 256 `
    --region $AWS_REGION 2>&1 | Out-Null

aws lambda put-function-concurrency `
    --function-name iot-traffic-lambda `
    --reserved-concurrent-executions 10 `
    --region $AWS_REGION 2>&1 | Out-Null

Write-Host "   OK" -ForegroundColor Green

# ========================================
# GLUE DATABASE
# ========================================
Write-Host "4. Glue Database..." -ForegroundColor Yellow
aws glue create-database `
    --database-input Name=iot_database,Description="Base de datos IoT" `
    --region $AWS_REGION 2>&1 | Out-Null
Write-Host "   OK" -ForegroundColor Green

# ========================================
# FIREHOSE
# ========================================
Write-Host "5. Firehose..." -ForegroundColor Yellow
$LAMBDA_ARN = aws lambda get-function --function-name iot-traffic-lambda --region $AWS_REGION --query 'Configuration.FunctionArn' --output text

aws firehose create-delivery-stream `
    --delivery-stream-name iot-traffic-firehose `
    --delivery-stream-type KinesisStreamAsSource `
    --kinesis-stream-source-configuration "KinesisStreamARN=arn:aws:kinesis:$AWS_REGION`:$ACCOUNT_ID`:stream/iot-traffic-stream,RoleARN=$ROLE_ARN" `
    --extended-s3-destination-configuration "BucketARN=arn:aws:s3:::$BUCKET_NAME,Prefix=raw/traffic_data/,ErrorOutputPrefix=errors/,RoleARN=$ROLE_ARN,BufferingHints={SizeInMBs=5,IntervalInSeconds=60},ProcessingConfiguration={Enabled=true,Processors=[{Type=Lambda,Parameters=[{ParameterName=LambdaArn,ParameterValue=$LAMBDA_ARN}]}]}" `
    --region $AWS_REGION 2>&1 | Out-Null

Start-Sleep -Seconds 10
Write-Host "   OK" -ForegroundColor Green

# ========================================
# GLUE CRAWLER
# ========================================
Write-Host "6. Glue Crawler..." -ForegroundColor Yellow
aws glue create-crawler `
    --name iot-traffic-crawler `
    --role $ROLE_ARN `
    --database-name iot_database `
    --targets "S3Targets=[{Path=s3://$BUCKET_NAME/raw/traffic_data/}]" `
    --region $AWS_REGION 2>&1 | Out-Null
Write-Host "   OK" -ForegroundColor Green


Write-Host ""
Write-Host "========================================" -ForegroundColor Green
Write-Host "ENVIANDO DATOS..." -ForegroundColor Green
Write-Host "========================================" -ForegroundColor Green
Write-Host ""

& "$PSScriptRoot\.venv\Scripts\python.exe" enviar_datos.py

Write-Host ""

# ========================================
# SUBIR SCRIPTS Y CREAR JOBS
# ========================================
Write-Host "7. Subiendo scripts a S3..." -ForegroundColor Yellow
aws s3 cp analisis_diario.py "s3://$BUCKET_NAME/scripts/" --region $AWS_REGION 2>&1 | Out-Null
aws s3 cp analisis_mensual.py "s3://$BUCKET_NAME/scripts/" --region $AWS_REGION 2>&1 | Out-Null
Write-Host "   OK" -ForegroundColor Green

Write-Host "8. Creando Glue Jobs..." -ForegroundColor Yellow

# Job Daily
aws glue create-job `
    --name iot-traffic-daily `
    --role $ROLE_ARN `
    --command '{
        "Name": "glueetl",
        "ScriptLocation": "s3://'"$BUCKET_NAME"'/scripts/analisis_diario.py",
        "PythonVersion": "3"
    }' `
    --default-arguments '{
        "--database": "iot_database",
        "--table": "traffic_data",
        "--output_path": "s3://'"$BUCKET_NAME"'/processed/daily/",
        "--enable-continuous-cloudwatch-log": "true"
    }' `
    --glue-version "4.0" `
    --number-of-workers 2 `
    --worker-type "G.1X" `
    --region $AWS_REGION 2>&1 | Out-Null

# Job Monthly
aws glue create-job `
    --name iot-traffic-monthly `
    --role $ROLE_ARN `
    --command '{
        "Name": "glueetl",
        "ScriptLocation": "s3://'"$BUCKET_NAME"'/scripts/analisis_mensual.py",
        "PythonVersion": "3"
    }' `
    --default-arguments '{
        "--database": "iot_database",
        "--table": "traffic_data",
        "--output_path": "s3://'"$BUCKET_NAME"'/processed/monthly/",
        "--enable-continuous-cloudwatch-log": "true"
    }' `
    --glue-version "4.0" `
    --number-of-workers 2 `
    --worker-type "G.1X" `
    --region $AWS_REGION 2>&1 | Out-Null

Write-Host "   OK" -ForegroundColor Green

# ========================================
# EJECUTAR CRAWLER Y JOBS
# ========================================
Write-Host "9. Ejecutando Glue Crawler..." -ForegroundColor Yellow
aws glue start-crawler --name iot-traffic-crawler --region $AWS_REGION 2>&1 | Out-Null
Start-Sleep -Seconds 3
Write-Host "   OK" -ForegroundColor Green

Write-Host "10. Ejecutando Glue Jobs..." -ForegroundColor Yellow
aws glue start-job-run --job-name iot-traffic-daily --region $AWS_REGION 2>&1 | Out-Null
aws glue start-job-run --job-name iot-traffic-monthly --region $AWS_REGION 2>&1 | Out-Null
Write-Host "   OK" -ForegroundColor Green

Write-Host ""
Write-Host "========================================" -ForegroundColor Green
Write-Host "SETUP COMPLETADO" -ForegroundColor Green
Write-Host "========================================" -ForegroundColor Green
Write-Host ""
Write-Host "Ver estado:" -ForegroundColor Cyan
Write-Host "  aws s3 ls s3://$BUCKET_NAME/raw/traffic_data/ --recursive" -ForegroundColor Yellow
Write-Host "  aws glue get-job-runs --job-name iot-traffic-daily --max-items 1" -ForegroundColor Yellow
Write-Host ""