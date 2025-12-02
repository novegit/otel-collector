package isiprocessor

import (
    "context"
    "strings"
    "sync"

    "go.opentelemetry.io/collector/component"
    "go.opentelemetry.io/collector/pdata/plog"
    "go.opentelemetry.io/collector/pdata/pcommon"
    "go.uber.org/zap"
)

type isiLogsProcessor struct {
    logger           *zap.Logger
    LabelName        string
    DefaultValue     string
    DeleteFields     []string
    InjectPurposeInLogs bool
    mappedNamespaces map[string]map[string]string
    namespaceMutex   *sync.Mutex
}

func NewIsiLogsProcessor(logger *zap.Logger, cfg *Config, nsMap map[string]map[string]string, nsMutex *sync.Mutex) *isiLogsProcessor {
    return &isiLogsProcessor{
        logger:           logger,
        LabelName:        cfg.LabelName,
        DefaultValue:     cfg.DefaultValue,
        DeleteFields:     cfg.DeleteFields,
        InjectPurposeInLogs: cfg.InjectPurposeInLogs,
        mappedNamespaces: nsMap,
        namespaceMutex:   nsMutex,
    }
}

func (p *isiLogsProcessor) Start(ctx context.Context, host component.Host) error {
    p.logger.Info("Logs processor started")
    return nil
}

func (p *isiLogsProcessor) Shutdown(ctx context.Context) error {
    p.logger.Info("Logs processor shutting down")
    return nil
}

func (p *isiLogsProcessor) ProcessLogs(_ context.Context, ld plog.Logs) (plog.Logs, error) {
    rlSlice := ld.ResourceLogs()
    for i := 0; i < rlSlice.Len(); i++ {
        rl := rlSlice.At(i)
        slSlice := rl.ScopeLogs()
        for j := 0; j < slSlice.Len(); j++ {
            sl := slSlice.At(j)
            logRecords := sl.LogRecords()
            for k := 0; k < logRecords.Len(); k++ {
                lr := logRecords.At(k)
                body := lr.Body()
                if body.Type() == pcommon.ValueTypeMap {
                    // read namespace from body
                    if kubernetesMap, ok := body.Map().Get("kubernetes"); ok && kubernetesMap.Type() == pcommon.ValueTypeMap {
                        if nsVal, ok := kubernetesMap.Map().Get("namespace_name"); ok {
                            namespace := nsVal.Str()
                            p.namespaceMutex.Lock()
                            var code string
                            if nsLabels, exists := p.mappedNamespaces[namespace]; exists {
                                code = nsLabels[p.LabelName]
                                if code == "" {
                                    code = p.DefaultValue
                                }
                            } else {
                                code = p.DefaultValue
                            }
                            if p.LabelName != "" && p.DefaultValue != "" && p.InjectPurposeInLogs {
                                body.Map().PutStr(p.LabelName, code)
                            }
                            p.namespaceMutex.Unlock()
                        }
                    }
                    // delete fields
                    applyDeleteFields(body.Map(), p.DeleteFields)
                }
            }
        }
    }
    return ld, nil
}

// call deleteNestedField with configured fields
func applyDeleteFields(attrs pcommon.Map, fields []string) {
    for _, field := range fields {
        deleteNestedField(attrs, field)
    }
}

// remove nested field, like "kubernetes.labels.pod-template-hash"
func deleteNestedField(attrs pcommon.Map, path string) {
    parts := strings.Split(path, ".")
    current := attrs

    for i, part := range parts {
        if i == len(parts)-1 {
            current.Remove(part)
            return
        }

        nestedVal, ok := current.Get(part)
        if !ok || nestedVal.Type() != pcommon.ValueTypeMap {
            return
        }

        current = nestedVal.Map()
    }
}