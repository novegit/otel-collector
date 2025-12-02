package isiprocessor

import (
    "context"
    "os"
    "os/signal"
    "sync"
    "sync/atomic"
    "time"

    "go.opentelemetry.io/collector/component"
    "go.opentelemetry.io/collector/pdata/pcommon"
    "go.opentelemetry.io/collector/pdata/pmetric"
    "go.uber.org/zap"
    corev1 "k8s.io/api/core/v1"
    "k8s.io/client-go/informers"
    "k8s.io/client-go/tools/cache"
)

type isiMetricsProcessor struct {
    logger           *zap.Logger
    LabelName        string
    DefaultValue     string
    Attribute        string
    InjectPurposeInLogs bool
    InjectPurposeInMetrics bool
    mappedNamespaces map[string]map[string]string
    namespaceMutex   *sync.Mutex
    cancel           context.CancelFunc
}

func NewIsiMetricsProcessor(logger *zap.Logger, cfg *Config, nsMap map[string]map[string]string, nsMutex *sync.Mutex) *isiMetricsProcessor {
    return &isiMetricsProcessor{
        logger:           logger,
        LabelName:        cfg.LabelName,
        DefaultValue:     cfg.DefaultValue,
        Attribute:        cfg.Attribute,
        InjectPurposeInLogs: cfg.InjectPurposeInLogs,
        InjectPurposeInMetrics: cfg.InjectPurposeInMetrics,
        mappedNamespaces: nsMap,
        namespaceMutex:   nsMutex,
    }
}

func (p *isiMetricsProcessor) Start(ctx context.Context, host component.Host) error {
    p.logger.Info("Metrics processor started")
    // start namespace metadata sync - only if at least one plugin is enabled
    if (p.InjectPurposeInMetrics || p.InjectPurposeInLogs) {
       go p.syncNamespaceData()
    } else {
       p.logger.Info("Namespace sync not active, both  injection-flags are  false)")
    }
    return nil
}

func (p *isiMetricsProcessor) Shutdown(ctx context.Context) error {
    p.logger.Info("Metrics processor shutting down")
    if p.cancel != nil {
        p.cancel()
    }
    return nil
}

func (p *isiMetricsProcessor) syncNamespaceData() {
    client, err := GetKubernetesClient()
    if err != nil {
        p.logger.Error("Cannot get Kubernetes client", zap.Error(err))
        return
    }

    factory := informers.NewSharedInformerFactoryWithOptions(client, time.Hour)
    informer := factory.Core().V1().Namespaces().Informer()

    informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
        AddFunc: func(obj interface{}) {
            nsObj := obj.(*corev1.Namespace)
            p.namespaceMutex.Lock()
            p.mappedNamespaces[nsObj.Name] = map[string]string{"purpose_code": nsObj.Labels["product"]}
            p.namespaceMutex.Unlock()
        },
        UpdateFunc: func(_, newObj interface{}) {
            nsObj := newObj.(*corev1.Namespace)
            p.namespaceMutex.Lock()
            p.mappedNamespaces[nsObj.Name] = map[string]string{"purpose_code": nsObj.Labels["product"]}
            p.namespaceMutex.Unlock()
        },
        DeleteFunc: func(obj interface{}) {
            nsObj := obj.(*corev1.Namespace)
            p.namespaceMutex.Lock()
            delete(p.mappedNamespaces, nsObj.Name)
            p.namespaceMutex.Unlock()
        },
    })

    ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
    p.cancel = cancel
    go informer.Run(ctx.Done())

    if !cache.WaitForNamedCacheSync("Namespaces informer", ctx.Done(), informer.HasSynced) {
        p.logger.Fatal("Failed to sync Namespaces!")
    }
    atomic.StoreInt32(new(int32), 1)
    <-ctx.Done()
}

func (p *isiMetricsProcessor) ProcessMetrics(_ context.Context, md pmetric.Metrics) (pmetric.Metrics, error) {
    rms := md.ResourceMetrics()
    for i := 0; i < rms.Len(); i++ {
        rm := rms.At(i)
        ilms := rm.ScopeMetrics()
        for j := 0; j < ilms.Len(); j++ {
            ilm := ilms.At(j)
            metrics := ilm.Metrics()
            for k := 0; k < metrics.Len(); k++ {
                metric := metrics.At(k)
                p.addLabelOp(metric)
            }
        }
    }
    return md, nil
}

func (p *isiMetricsProcessor) addLabelOp(metric pmetric.Metric) {
    if !p.InjectPurposeInMetrics {
        return
    }
    rangeDataPointAttributes(metric, func(attrs pcommon.Map) bool {
        if ns, found := attrs.Get("namespace"); found {
            p.namespaceMutex.Lock()
            defer p.namespaceMutex.Unlock()

            if nsLabels, ok := p.mappedNamespaces[ns.Str()]; ok {
                code := nsLabels["purpose_code"]
                if code == "" {
                    code = p.DefaultValue
                }
                attrs.PutStr(p.LabelName, code)
            } else {
                attrs.PutStr(p.LabelName, p.DefaultValue)
            }
        }
        return true
    })
}

func rangeDataPointAttributes(metric pmetric.Metric, f func(pcommon.Map) bool) {
    switch metric.Type() {
    case pmetric.MetricTypeGauge:
        for i := 0; i < metric.Gauge().DataPoints().Len(); i++ {
            if !f(metric.Gauge().DataPoints().At(i).Attributes()) {
                return
            }
        }
    case pmetric.MetricTypeSum:
        for i := 0; i < metric.Sum().DataPoints().Len(); i++ {
            if !f(metric.Sum().DataPoints().At(i).Attributes()) {
                return
            }
        }
    case pmetric.MetricTypeHistogram:
        for i := 0; i < metric.Histogram().DataPoints().Len(); i++ {
            if !f(metric.Histogram().DataPoints().At(i).Attributes()) {
                return
            }
        }
    }
}