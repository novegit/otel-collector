package isiprocessor

import (
    "context"
    "sync"

    "go.opentelemetry.io/collector/component"
    "go.opentelemetry.io/collector/consumer"
    "go.opentelemetry.io/collector/processor"
    "go.opentelemetry.io/collector/processor/processorhelper"
)

const typeStr = "isiprocessor"

var processorCapabilities = consumer.Capabilities{MutatesData: true}

func createDefaultConfig() component.Config {
    return &Config{
        LabelName:              "purpose",
        DefaultValue:           "P",
        Attribute:              "I",
        DeleteFields:           []string{""},
        InjectPurposeInLogs:    true,
        InjectPurposeInMetrics: true,

    }
}

func NewFactory() processor.Factory {
    return processor.NewFactory(
        component.MustNewType(typeStr),
        createDefaultConfig,
        processor.WithLogs(createLogsProcessor, component.StabilityLevelAlpha),
        processor.WithMetrics(createMetricsProcessor, component.StabilityLevelAlpha),
    )
}

// common namespace cache for metrics / logs
var (
    nsMap   = make(map[string]map[string]string)
    nsMutex = &sync.Mutex{}
)

func createLogsProcessor(
    ctx context.Context,
    set processor.Settings,
    cfg component.Config,
    nextConsumer consumer.Logs) (processor.Logs, error) {

    isiProcessorCfg := cfg.(*Config)
    logsProcessor := NewIsiLogsProcessor(set.Logger, isiProcessorCfg, nsMap, nsMutex)

    return processorhelper.NewLogs(
        ctx,
        set,
        cfg,
        nextConsumer,
        logsProcessor.ProcessLogs,
        processorhelper.WithStart(logsProcessor.Start),
        processorhelper.WithShutdown(logsProcessor.Shutdown),
        processorhelper.WithCapabilities(processorCapabilities),
    )
}

func createMetricsProcessor(
    ctx context.Context,
    set processor.Settings,
    cfg component.Config,
    nextConsumer consumer.Metrics) (processor.Metrics, error) {

    isiProcessorCfg := cfg.(*Config)
    metricsProcessor := NewIsiMetricsProcessor(set.Logger, isiProcessorCfg, nsMap, nsMutex)

    return processorhelper.NewMetrics(
        ctx,
        set,
        cfg,
        nextConsumer,
        metricsProcessor.ProcessMetrics,
        processorhelper.WithStart(metricsProcessor.Start),
        processorhelper.WithShutdown(metricsProcessor.Shutdown),
        processorhelper.WithCapabilities(processorCapabilities),
    )
}