// Command ucloud-stored is the unified Store node daemon: it serves the chunk
// store (resident sendfile reads + hedged S3 extent fills + virtual nydusd
// blobs + replica mirroring), the SQLite chunk index (when serve_index is set),
// and the build package cache + GitHub git fetch proxy (when package_cache is
// configured), all inside one static Go binary.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

func newHTTPServer(handler http.Handler) *http.Server {
	return &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       5 * time.Minute,
		MaxHeaderBytes:    64 << 10,
		ErrorLog:          log.New(os.Stderr, "", log.LstdFlags),
	}
}

func main() {
	configPath := flag.String("config", "", "path to chunk-store.json")
	storeListen := flag.String("store-listen", "", "override store_node.listen")
	indexListen := flag.String("index-listen", "", "override index_listen")
	pkgListen := flag.String("package-cache-listen", "", "override store_node.package_cache.listen")
	flag.Parse()

	if *configPath == "" {
		log.Fatal("--config is required")
	}
	cfg, err := loadConfig(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	if cfg.StoreNode == nil {
		fmt.Println("immutable_environments.chunk_store.store_node is not configured")
		os.Exit(exitNotConfigured)
	}
	if err := cfg.validate(); err != nil {
		log.Fatal(err)
	}
	readTok, err := readToken(cfg.ReadTokenFile)
	if err != nil {
		log.Fatal(err)
	}
	writeTok, err := readToken(cfg.WriteTokenFile)
	if err != nil {
		log.Fatal(err)
	}
	auth, err := newTokenAuth(readTok, writeTok)
	if err != nil {
		log.Fatal(err)
	}
	ak, sk, err := cfg.credentials()
	if err != nil {
		log.Fatal(err)
	}
	signer, err := newS3Signer(cfg.Endpoint, cfg.Bucket, cfg.Region, ak, sk, cfg.ForcePathStyle)
	if err != nil {
		log.Fatal(err)
	}
	s3 := newHTTPS3Client(signer, cfg.Prefix, cfg.StoreNode.S3Concurrency, cfg.URLTTLSeconds)

	cache, err := openExtentCache(cfg.StoreNode.CacheDir, cfg.StoreNode.CacheBytes, cfg.StoreNode.ExtentBytes, cfg.StoreNode.Replica)
	if err != nil {
		log.Fatal(err)
	}
	node := newChunkStoreNode(cache, s3, cfg.StoreNode.ExtentBytes, cfg.StoreNode.S3Concurrency)

	var (
		servers  []*http.Server
		closers  []func()
		indexSvc *chunkIndexService
	)

	// 1. Optional SQLite chunk index server (when store_node.serve_index is true).
	if cfg.StoreNode.ServeIndex {
		db, err := openChunkIndexDB(cfg.IndexDatabase)
		if err != nil {
			log.Fatal(err)
		}
		closers = append(closers, func() { _ = db.Close() })
		indexSvc = newChunkIndexService(db, s3, cfg.Prefix, cfg.StoreNode.URL, cfg.URLTTLSeconds)
		addr := cfg.IndexListen
		if *indexListen != "" {
			addr = *indexListen
		}
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			log.Fatalf("listen index %s: %v", addr, err)
		}
		srv := newHTTPServer(&indexHTTPHandler{svc: indexSvc, auth: auth})
		servers = append(servers, srv)
		log.Printf("ucloud-stored: chunk-index listening on %s (db=%s)", ln.Addr(), cfg.IndexDatabase)
		go func() {
			if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
				log.Fatalf("chunk-index server: %v", err)
			}
		}()
	}

	// 2. Main chunk store server (extents + S3 fills + virtual blobs).
	var blobs *virtualBlobs
	if cfg.virtualBlobsEnabled() {
		var loc indexLocator
		if indexSvc != nil {
			loc = indexSvc
		} else if cfg.IndexURL != "" {
			loc = &remoteIndexLocator{
				baseURL: cfg.IndexURL,
				token:   string(writeTok),
				client:  &http.Client{Timeout: 60 * time.Second},
			}
		}
		blobs = newVirtualBlobs(node, loc)
	}
	if cfg.StoreNode.Replica {
		mirror := newReplicaMirror(node, cfg.Prefix, time.Duration(cfg.StoreNode.MirrorSeconds)*time.Second, 16)
		node.mirror = mirror
		mirror.start()
		closers = append(closers, mirror.stop)
	}
	sAddr := cfg.StoreNode.Listen
	if *storeListen != "" {
		sAddr = *storeListen
	}
	sLn, err := net.Listen("tcp", sAddr)
	if err != nil {
		log.Fatalf("listen store %s: %v", sAddr, err)
	}
	storeSrv := newHTTPServer(&storeHTTPHandler{node: node, blobs: blobs, auth: auth})
	servers = append(servers, storeSrv)
	log.Printf("ucloud-stored: chunk-store listening on %s (%d extents in %s, replica=%v)",
		sLn.Addr(), cache.count(), cfg.StoreNode.CacheDir, cfg.StoreNode.Replica)
	go func() {
		if err := storeSrv.Serve(sLn); err != nil && err != http.ErrServerClosed {
			log.Fatalf("chunk-store server: %v", err)
		}
	}()

	// 3. Optional build package cache + GitHub git fetch proxy.
	if pcCfg := cfg.StoreNode.PackageCache; pcCfg != nil {
		pc, err := newPackageCache(pcCfg)
		if err != nil {
			log.Fatal(err)
		}
		pAddr := pcCfg.Listen
		if *pkgListen != "" {
			pAddr = *pkgListen
		}
		pLn, err := net.Listen("tcp", pAddr)
		if err != nil {
			log.Fatalf("listen package-cache %s: %v", pAddr, err)
		}
		pkgSrv := newHTTPServer(pc)
		servers = append(servers, pkgSrv)
		log.Printf("ucloud-stored: package-cache listening on %s (cache=%s)", pLn.Addr(), pcCfg.CacheDir)
		go func() {
			if err := pkgSrv.Serve(pLn); err != nil && err != http.ErrServerClosed {
				log.Fatalf("package-cache server: %v", err)
			}
		}()
	}

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh
	log.Printf("ucloud-stored: received %v, shutting down", sig)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for _, srv := range servers {
		wg.Add(1)
		go func(s *http.Server) {
			defer wg.Done()
			_ = s.Shutdown(ctx)
		}(srv)
	}
	wg.Wait()
	for _, fn := range closers {
		fn()
	}
}
