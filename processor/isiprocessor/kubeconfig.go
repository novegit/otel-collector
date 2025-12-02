package isiprocessor

import (
	"log"
	"os"
	"path/filepath"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/homedir"
)

func loadInclusterConfig() (*rest.Config, error) {
	return rest.InClusterConfig()
}

func loadLocalConfig() (*rest.Config, error) {
	kubeconfig := os.Getenv("KUBECONFIG")

	if kubeconfig == "" {
		kubeconfig = filepath.Join(homedir.HomeDir(), ".kube", "config")
	}

	return clientcmd.BuildConfigFromFlags("", kubeconfig)
}

func GetKubeConfig() (*rest.Config, error) {
	if os.Getenv("KUBERNETES_PORT") == "" {
		log.Printf("[DEBUG] Loading local KubeConfig")
		return loadLocalConfig()
	} else {
		return loadInclusterConfig()
	}
}

func GetKubernetesClient() (*kubernetes.Clientset, error) {
	config, err := GetKubeConfig()
	if err != nil {
		return &kubernetes.Clientset{}, err
	}

	return kubernetes.NewForConfig(config)
}
