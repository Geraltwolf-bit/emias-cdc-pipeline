package com.healthcare.flink;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;

/**
 * Main Flink job for EMIAS CDC pipeline.
 * Uses pure Table API, which is the standard for SQL-based streaming jobs.
 */
public class CdcPipelineJob {
    
    public static void main(String[] args) throws Exception {
        // Step 1: Create Table Environment in Streaming Mode
        EnvironmentSettings settings = EnvironmentSettings.newInstance()
                .inStreamingMode()
                .build();
        TableEnvironment tableEnv = TableEnvironment.create(settings);
        
        // Configure checkpointing via Table API config
        tableEnv.getConfig().set("execution.checkpointing.interval", "30s");
        
        // Step 2: Register Kafka source
        System.out.println("✓ Registering Kafka source table...");
        tableEnv.executeSql(
            "CREATE TABLE kafka_appointments (" +
            "    appointment_id STRING," +
            "    status STRING," +
            "    patient_id INT," +
            "    mo_id INT," +
            "    doctor_id INT," +
            "    doctor_speciality STRING," +
            "    time_slot STRING," +
            "    load_time STRING," +
            "    event_time AS TO_TIMESTAMP(REPLACE(load_time, 'T', ' '), 'yyyy-MM-dd HH:mm:ss.SSSSSS')," +
            "    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND" +
            ") WITH (" +
            "    'connector' = 'kafka'," +
            "    'topic' = 'emias_appointments'," +
            "    'properties.bootstrap.servers' = 'kafka:9092'," +
            "    'properties.group.id' = 'flink-cdc-group'," +
            "    'scan.startup.mode' = 'earliest-offset'," +
            "    'format' = 'avro-confluent'," +
            "    'avro-confluent.url' = 'http://schema-registry:8081'" +
            ")"
        );
        
        // Step 3: Register Iceberg catalog
        System.out.println("✓ Registering Iceberg catalog...");
        tableEnv.executeSql(
            "CREATE CATALOG lakehouse WITH (" +
            "    'type' = 'iceberg'," +
            "    'catalog-type' = 'rest'," +
            "    'uri' = 'http://iceberg-catalog:8181'," +
            "    'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO'," +
            "    's3.endpoint' = 'http://minio:9000'," +
            "    's3.region' = 'us-east-1'," +
            "    's3.path-style-access' = 'true'," +
            "    's3.access-key-id' = 'admin'," +
            "    's3.secret-access-key' = '11111111'," +
            "    'warehouse' = 's3a://emias-lakehouse/warehouse/feature_store/'" +
            ")"
        );
        tableEnv.executeSql("USE CATALOG lakehouse");
        
        // Step 4: Submit the INSERT pipelines
        // Note: executeSql("INSERT INTO ...") submits the streaming job and returns a TableResult.
        // We DO NOT call env.execute() here.
        System.out.println("✓ Submitting appointments_history pipeline...");
        TableResult historyResult = tableEnv.executeSql(
            "INSERT INTO db.appointments_history " +
            "SELECT " +
            "    appointment_id, status, patient_id, mo_id, doctor_speciality, doctor_id, " +
            "    CAST(TO_TIMESTAMP(REPLACE(time_slot, 'T', ' '), 'yyyy-MM-dd HH:mm:ss.SSSSSS') AS TIMESTAMP(3)) AS time_slot, " +
            "    CAST(TO_TIMESTAMP(REPLACE(load_time, 'T', ' '), 'yyyy-MM-dd HH:mm:ss.SSSSSS') AS TIMESTAMP(3)) AS load_time " +
            "FROM default_catalog.default_database.kafka_appointments"
        );
        
        System.out.println("✓ Submitting appointments_actual pipeline...");
        TableResult actualResult = tableEnv.executeSql(
            "INSERT INTO db.appointments_actual " +
            "SELECT " +
            "    appointment_id, status, patient_id, mo_id, doctor_speciality, doctor_id, " +
            "    CASE WHEN status = 'cancel' THEN CAST(NULL AS TIMESTAMP(3)) " +
            "         ELSE CAST(TO_TIMESTAMP(REPLACE(time_slot, 'T', ' '), 'yyyy-MM-dd HH:mm:ss.SSSSSS') AS TIMESTAMP(3)) " +
            "    END AS time_slot, " +
            "    CAST(TO_TIMESTAMP(REPLACE(load_time, 'T', ' '), 'yyyy-MM-dd HH:mm:ss.SSSSSS') AS TIMESTAMP(3)) AS load_time " +
            "FROM default_catalog.default_database.kafka_appointments"
        );
        
        System.out.println("✅ EMIAS CDC Pipeline submitted successfully!");
        System.out.println("History Job ID: " + historyResult.getJobClient().get().getJobID());
        System.out.println("Actual Job ID: " + actualResult.getJobClient().get().getJobID());
        
        // Keep the main thread alive so 'flink run' stays attached and shows logs
        historyResult.await();
    }
}