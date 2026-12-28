/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/fileserver/api/v1alpha1"
	"github.com/scclabs/fileserver/internal/config"
	"github.com/scclabs/fileserver/internal/ffsclient"
	"github.com/scclabs/fileserver/internal/fileserve"
)

func (a *app) dataClient(
	ctx context.Context, cl client.Client, restCfg *rest.Config, t *target,
) (*ffsclient.Client, error) {
	fc := &ffsclient.Client{
		HTTPClient: a.httpClient,
	}
	cfg, _ := a.platformConfig(ctx, cl)
	customHost := ""
	if !t.virtual() {
		customHost = t.fs.Spec.Hostname
	}
	mode := a.targetAuthMode(ctx, cl, t)

	// 1. Resolve endpoint & transport.
	if a.endpoint != "" {
		fc.BaseURL = strings.TrimRight(a.endpoint, "/")
	} else {
		transport := strings.ToLower(strings.TrimSpace(a.transport))
		if transport == "" || transport == "auto" {
			if os.Getenv("KUBERNETES_SERVICE_HOST") != "" {
				transport = "service"
			} else if a.urlOf(ctx, cl, t) != "" {
				transport = "gateway"
			} else {
				transport = "apiserver-proxy"
			}
		}
		switch transport {
		case "gateway":
			u := a.urlOf(ctx, cl, t)
			if u == "" {
				return nil, fmt.Errorf("no gateway URL for %s/%s; pass --endpoint or --transport apiserver-proxy", t.ns, t.nm)
			}
			fc.BaseURL = strings.TrimRight(u, "/")
		case "service":
			svcHost := fmt.Sprintf("%s.%s.svc", a.routerService, a.operatorNS)
			prefix := config.PathPrefixFor(cfg, t.ns, t.nm, customHost)
			if prefix != "" {
				fc.BaseURL = "http://" + svcHost + prefix
			} else {
				fc.BaseURL = "http://" + svcHost
				fc.HostHeader = config.HostFor(cfg, t.ns, t.nm, customHost)
			}
		case "apiserver-proxy":
			if restCfg == nil || restCfg.Host == "" {
				return nil, errors.New("apiserver-proxy requires a valid kubeconfig rest.Config")
			}
			prefix := config.PathPrefixFor(cfg, t.ns, t.nm, customHost)
			if prefix == "" {
				return nil, errors.New("apiserver-proxy requires gateway.routingMode=Path")
			}
			if fc.HTTPClient == nil {
				rt, err := rest.TransportFor(restCfg)
				if err != nil {
					return nil, fmt.Errorf("build apiserver transport: %w", err)
				}
				fc.HTTPClient = &http.Client{Transport: rt}
			}
			fc.BaseURL = fmt.Sprintf("%s/api/v1/namespaces/%s/services/http:%s:80/proxy%s",
				strings.TrimRight(restCfg.Host, "/"), a.operatorNS, a.routerService, prefix)
			fc.AuthHeader = fileserve.HeaderProxyAuthorization
		default:
			return nil, usageError{fmt.Errorf(
				"unsupported transport %q (expected auto, gateway, service, or apiserver-proxy)", transport)}
		}
	}

	// 2. Resolve authentication credentials.
	switch {
	case a.token != "":
		fc.BearerToken = a.token
	case a.apiKey != "":
		fc.APIKey = a.apiKey
	case a.useKubeToken || mode == v1.AuthModeKubernetes:
		tok, err := extractKubeBearerToken(restCfg)
		if err != nil {
			return nil, err
		}
		fc.BearerToken = tok
	case mode == v1.AuthModeBasic:
		creds, err := a.loadCredentials(ctx, cl, t)
		if err != nil {
			return nil, err
		}
		fc.Username, fc.Password = creds.User, creds.Password
	case mode == v1.AuthModeExternal:
		// External auth may rely on URL query signature or external token;
		// try kubeconfig bearer token if present, else let caller pass --token/--api-key.
		if tok, err := extractKubeBearerToken(restCfg); err == nil && tok != "" {
			fc.BearerToken = tok
		}
	}
	return fc, nil
}

func extractKubeBearerToken(restCfg *rest.Config) (string, error) {
	if restCfg == nil {
		return "", errors.New("no Kubernetes rest.Config available for bearer token")
	}
	if restCfg.BearerToken != "" {
		return restCfg.BearerToken, nil
	}
	if restCfg.BearerTokenFile != "" {
		b, err := os.ReadFile(restCfg.BearerTokenFile)
		if err != nil {
			return "", fmt.Errorf("read kube bearer token file: %w", err)
		}
		if tok := strings.TrimSpace(string(b)); tok != "" {
			return tok, nil
		}
	}
	return "", errors.New("kubeconfig does not carry a bearer token; pass --token or --api-key")
}

func (a *app) cmdLS(ctx context.Context, cl client.Client, restCfg *rest.Config, ns string, args []string) error {
	fsFlags := flag.NewFlagSet("ls", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	limit := fsFlags.Int("limit", 200, "maximum number of entries")
	cursor := fsFlags.String("cursor", "", "pagination cursor")
	sortBy := fsFlags.String("sort", "name", "sort field: name|size|mtime")
	order := fsFlags.String("order", "asc", "sort order: asc|desc")
	pos, err := parseFlexibleFlags(fsFlags, args)
	if err != nil {
		return err
	}
	if len(pos) < 1 || len(pos) > 2 {
		return usageError{errors.New("ls requires <target> [path]")}
	}
	remotePath := "/"
	if len(pos) == 2 {
		remotePath = pos[1]
	}
	t, err := a.resolve(ctx, cl, ns, pos[0])
	if err != nil {
		return err
	}
	fc, err := a.dataClient(ctx, cl, restCfg, t)
	if err != nil {
		return err
	}
	resp, err := fc.List(ctx, remotePath, ffsclient.ListOptions{
		Limit: *limit, Cursor: *cursor, Sort: *sortBy, Order: *order,
	})
	if err != nil {
		return err
	}
	if a.jsonOut {
		return a.writeJSON(resp)
	}
	tw := tabwriter.NewWriter(a.stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "MODE\tSIZE\tMODIFIED\tNAME")
	for _, e := range resp.Entries {
		name := e.Name
		if e.IsDir {
			name += "/"
		}
		sz := strconv.FormatInt(e.Size, 10)
		if e.IsDir {
			sz = "-"
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", orDash(e.Mode), sz, e.ModTime.UTC().Format(time.RFC3339), name)
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	if resp.Truncated && resp.NextCursor != "" {
		_, _ = fmt.Fprintf(a.stderr, "truncated; pass --cursor %s for next page\n", resp.NextCursor)
	}
	return nil
}

func (a *app) cmdStat(ctx context.Context, cl client.Client, restCfg *rest.Config, ns string, args []string) error {
	fsFlags := flag.NewFlagSet("stat", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	checksum := fsFlags.Bool("checksum", false, "compute SHA-256 checksum for regular files")
	pos, err := parseFlexibleFlags(fsFlags, args)
	if err != nil {
		return err
	}
	if len(pos) < 1 || len(pos) > 2 {
		return usageError{errors.New("stat requires <target> [path]")}
	}
	remotePath := "/"
	if len(pos) == 2 {
		remotePath = pos[1]
	}
	t, err := a.resolve(ctx, cl, ns, pos[0])
	if err != nil {
		return err
	}
	fc, err := a.dataClient(ctx, cl, restCfg, t)
	if err != nil {
		return err
	}
	st, err := fc.Stat(ctx, remotePath, *checksum)
	if err != nil {
		return err
	}
	if a.jsonOut {
		return a.writeJSON(st)
	}
	tw := tabwriter.NewWriter(a.stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintf(tw, "PATH\t%s\nTYPE\t%s\nMODE\t%s\nSIZE\t%d\nMODIFIED\t%s\n",
		st.Path, boolType(st.IsDir), st.Mode, st.Size, st.ModTime.UTC().Format(time.RFC3339))
	if st.ETag != "" {
		_, _ = fmt.Fprintf(tw, "ETAG\t%s\n", st.ETag)
	}
	if st.SHA256 != "" {
		_, _ = fmt.Fprintf(tw, "SHA256\t%s\n", st.SHA256)
	}
	if st.FS != nil {
		_, _ = fmt.Fprintf(tw, "FS_TOTAL\t%d\nFS_AVAIL\t%d\n", st.FS.TotalBytes, st.FS.AvailBytes)
	}
	return tw.Flush()
}

func boolType(isDir bool) string {
	if isDir {
		return "dir"
	}
	return "file"
}

func (a *app) cmdSearch(ctx context.Context, cl client.Client, restCfg *rest.Config, ns string, args []string) error {
	fsFlags := flag.NewFlagSet("search", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	limit := fsFlags.Int("limit", 200, "maximum number of results")
	cursor := fsFlags.String("cursor", "", "pagination cursor")
	pos, err := parseFlexibleFlags(fsFlags, args)
	if err != nil {
		return err
	}
	if len(pos) < 2 || len(pos) > 3 {
		return usageError{errors.New("search requires <target> <query> [path]")}
	}
	remotePath := "/"
	if len(pos) == 3 {
		remotePath = pos[2]
	}
	t, err := a.resolve(ctx, cl, ns, pos[0])
	if err != nil {
		return err
	}
	fc, err := a.dataClient(ctx, cl, restCfg, t)
	if err != nil {
		return err
	}
	resp, err := fc.Search(ctx, remotePath, pos[1], ffsclient.ListOptions{Limit: *limit, Cursor: *cursor})
	if err != nil {
		return err
	}
	if a.jsonOut {
		return a.writeJSON(resp)
	}
	for _, e := range resp.Entries {
		name := e.Name
		if e.IsDir {
			name += "/"
		}
		_, _ = fmt.Fprintln(a.stdout, name)
	}
	return nil
}

func (a *app) cmdCat(ctx context.Context, cl client.Client, restCfg *rest.Config, ns string, args []string) error {
	fsFlags := flag.NewFlagSet("cat", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	offset := fsFlags.Int64("offset", 0, "starting byte offset")
	length := fsFlags.Int64("length", 0, "maximum number of bytes to read")
	tail := fsFlags.Int64("tail", 0, "read the last N bytes of the file")
	pos, err := parseFlexibleFlags(fsFlags, args)
	if err != nil {
		return err
	}
	if len(pos) != 2 {
		return usageError{errors.New("cat requires <target> <path>")}
	}
	t, err := a.resolve(ctx, cl, ns, pos[0])
	if err != nil {
		return err
	}
	fc, err := a.dataClient(ctx, cl, restCfg, t)
	if err != nil {
		return err
	}
	return fc.Cat(ctx, pos[1], *offset, *length, *tail, a.stdout)
}

func (a *app) cmdPut(ctx context.Context, cl client.Client, restCfg *rest.Config, ns string, args []string) error {
	fsFlags := flag.NewFlagSet("put", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	filePath := fsFlags.String("file", "-", "local file to upload ('-' reads stdin)")
	mkdirs := fsFlags.Bool("mkdirs", true, "create missing parent directories")
	mode := fsFlags.String("mode", "", "file permissions (e.g. 0755)")
	sha := fsFlags.Bool("sha256", false, "verify SHA-256 checksum on upload (local file only)")
	ifMatch := fsFlags.String("if-match", "", "only overwrite if ETag matches")
	ifNoneMatch := fsFlags.String("if-none-match", "", "only create if target does not match (e.g. '*')")
	pos, err := parseFlexibleFlags(fsFlags, args)
	if err != nil {
		return err
	}
	if len(pos) != 2 {
		return usageError{errors.New("put requires <target> <remote-path>")}
	}
	t, err := a.resolve(ctx, cl, ns, pos[0])
	if err != nil {
		return err
	}
	fc, err := a.dataClient(ctx, cl, restCfg, t)
	if err != nil {
		return err
	}
	var wr any
	if *filePath == "-" {
		in := a.stdin
		if in == nil {
			in = os.Stdin
		}
		wr, err = fc.Put(ctx, pos[1], in, ffsclient.PutOptions{
			Mkdirs: *mkdirs, Mode: *mode, IfMatch: *ifMatch, IfNoneMatch: *ifNoneMatch,
		})
	} else {
		wr, err = fc.UploadFile(ctx, pos[1], *filePath, ffsclient.UploadOptions{
			Mkdirs: *mkdirs, Mode: *mode, Checksum: *sha, IfMatch: *ifMatch, IfNoneMatch: *ifNoneMatch,
		})
	}
	if err != nil {
		return err
	}
	if a.jsonOut {
		return a.writeJSON(wr)
	}
	_, _ = fmt.Fprintf(a.stdout, "uploaded %s\n", pos[1])
	return nil
}

func parseRemoteSpec(spec string) (targetName, remotePath string, isRemote bool) {
	// Avoid misinterpreting Windows drive letters or local paths with leading ./ or /.
	if strings.HasPrefix(spec, "/") || strings.HasPrefix(spec, "./") || strings.HasPrefix(spec, "../") {
		return "", "", false
	}
	idx := strings.IndexByte(spec, ':')
	if idx <= 1 {
		return "", "", false
	}
	left := spec[:idx]
	if strings.Contains(left, "://") {
		return "", "", false
	}
	// Allow ffs/<name>:<path> and pvc/<name>:<path>, reject arbitrary local paths with colons.
	hasSlash := strings.Contains(left, "/")
	if strings.Count(left, "/") > 1 || (hasSlash && !strings.HasPrefix(left, "ffs/") && !strings.HasPrefix(left, "pvc/")) {
		return "", "", false
	}
	rp := spec[idx+1:]
	if rp == "" {
		rp = "/"
	}
	return left, rp, true
}

func parseByteSize(raw string) (int64, error) {
	q, err := resource.ParseQuantity(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid byte size %q: %w", raw, err)
	}
	v := q.Value()
	if v <= 0 {
		return 0, fmt.Errorf("byte size %q must be positive", raw)
	}
	return v, nil
}

func (a *app) cmdCP(ctx context.Context, cl client.Client, restCfg *rest.Config, ns string, args []string) error {
	fsFlags := flag.NewFlagSet("cp", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	resume := fsFlags.Bool("resume", false, "force resumable chunked upload / ranged download")
	chunkSizeStr := fsFlags.String("chunk-size", "16Mi", "chunk size for resumable uploads (e.g. 16Mi)")
	sha := fsFlags.Bool("sha256", false, "verify SHA-256 checksum on file uploads")
	overwrite := fsFlags.Bool("overwrite", true, "overwrite existing files when extracting directories")
	release := fsFlags.Bool("release", false, "release isolated backend Pod immediately after transfer")
	pos, err := parseFlexibleFlags(fsFlags, args)
	if err != nil {
		return err
	}
	if len(pos) != 2 {
		return usageError{errors.New("cp requires <src> <dst> (one side must be <target>:<remote-path>)")}
	}
	chunkSize, err := parseByteSize(*chunkSizeStr)
	if err != nil {
		return usageError{err}
	}
	srcTarget, srcRemote, srcIsRemote := parseRemoteSpec(pos[0])
	dstTarget, dstRemote, dstIsRemote := parseRemoteSpec(pos[1])
	if srcIsRemote == dstIsRemote {
		return usageError{errors.New("exactly one of <src> or <dst> must be remote (<target>:<remote-path>)")}
	}

	targetName := srcTarget
	if dstIsRemote {
		targetName = dstTarget
	}
	t, err := a.resolve(ctx, cl, ns, targetName)
	if err != nil {
		return err
	}
	fc, err := a.dataClient(ctx, cl, restCfg, t)
	if err != nil {
		return err
	}

	var result any
	if dstIsRemote {
		localPath := pos[0]
		fi, err := os.Stat(localPath)
		if err != nil {
			return err
		}
		if fi.IsDir() {
			ex, err := fc.UploadDir(ctx, dstRemote, localPath, *overwrite)
			if err != nil {
				return err
			}
			result = ex
			if !a.jsonOut {
				_, _ = fmt.Fprintf(a.stdout, "uploaded directory %s -> %s:%s (%d files, %d bytes)\n",
					localPath, targetName, dstRemote, ex.ExtractedFiles, ex.TotalBytes)
			}
		} else {
			remoteFile := dstRemote
			if strings.HasSuffix(remoteFile, "/") {
				remoteFile = path.Join(remoteFile, filepath.Base(localPath))
			}
			wr, err := fc.UploadFile(ctx, remoteFile, localPath, ffsclient.UploadOptions{
				Mkdirs:    true,
				Checksum:  *sha,
				Resume:    *resume,
				ChunkSize: chunkSize,
			})
			if err != nil {
				return err
			}
			result = wr
			if !a.jsonOut {
				_, _ = fmt.Fprintf(a.stdout, "uploaded %s -> %s:%s (%d bytes)\n", localPath, targetName, remoteFile, wr.Size)
			}
		}
	} else {
		localPath := pos[1]
		st, err := fc.Stat(ctx, srcRemote, false)
		if err != nil {
			return err
		}
		if st.IsDir {
			count, err := fc.DownloadDir(ctx, srcRemote, localPath)
			if err != nil {
				return err
			}
			result = map[string]any{"downloadedFiles": count, "destination": localPath}
			if !a.jsonOut {
				_, _ = fmt.Fprintf(a.stdout, "downloaded directory %s:%s -> %s (%d files)\n",
					targetName, srcRemote, localPath, count)
			}
		} else {
			dstFile := localPath
			if lfi, err := os.Stat(localPath); err == nil && lfi.IsDir() {
				dstFile = filepath.Join(localPath, path.Base(srcRemote))
			}
			n, err := fc.DownloadFile(ctx, srcRemote, dstFile, *resume)
			if err != nil {
				return err
			}
			result = map[string]any{"bytes": n, "destination": dstFile}
			if !a.jsonOut {
				_, _ = fmt.Fprintf(a.stdout, "downloaded %s:%s -> %s (%d bytes)\n", targetName, srcRemote, dstFile, n)
			}
		}
	}

	if *release {
		rel, rerr := fc.Release(ctx, false)
		if rerr != nil {
			return rerr
		}
		if a.jsonOut {
			return a.writeJSON(map[string]any{"transfer": result, "release": rel})
		}
		if rel.Released {
			_, _ = fmt.Fprintf(a.stdout, "released backend pod for %s/%s\n", t.ns, t.nm)
		}
		return nil
	}
	if a.jsonOut {
		return a.writeJSON(result)
	}
	return nil
}

func (a *app) cmdMkdir(ctx context.Context, cl client.Client, restCfg *rest.Config, ns string, args []string) error {
	fsFlags := flag.NewFlagSet("mkdir", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	parents := fsFlags.Bool("parents", true, "create parent directories as needed")
	pos, err := parseFlexibleFlags(fsFlags, args)
	if err != nil {
		return err
	}
	if len(pos) != 2 {
		return usageError{errors.New("mkdir requires <target> <path>")}
	}
	t, err := a.resolve(ctx, cl, ns, pos[0])
	if err != nil {
		return err
	}
	fc, err := a.dataClient(ctx, cl, restCfg, t)
	if err != nil {
		return err
	}
	if err := fc.Mkdir(ctx, pos[1], *parents); err != nil {
		return err
	}
	if a.jsonOut {
		return a.writeJSON(map[string]any{"created": pos[1]})
	}
	_, _ = fmt.Fprintf(a.stdout, "created %s\n", pos[1])
	return nil
}

func (a *app) cmdMove(ctx context.Context, cl client.Client, restCfg *rest.Config, ns string, args []string) error {
	fsFlags := flag.NewFlagSet("mv", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	overwrite := fsFlags.Bool("overwrite", false, "overwrite destination if it exists")
	mkdirs := fsFlags.Bool("mkdirs", false, "create missing parent directories at destination")
	pos, err := parseFlexibleFlags(fsFlags, args)
	if err != nil {
		return err
	}
	if len(pos) != 3 {
		return usageError{errors.New("mv requires <target> <src> <dst>")}
	}
	t, err := a.resolve(ctx, cl, ns, pos[0])
	if err != nil {
		return err
	}
	fc, err := a.dataClient(ctx, cl, restCfg, t)
	if err != nil {
		return err
	}
	if err := fc.Move(ctx, pos[1], pos[2], *overwrite, *mkdirs); err != nil {
		return err
	}
	if a.jsonOut {
		return a.writeJSON(map[string]any{"from": pos[1], "to": pos[2]})
	}
	_, _ = fmt.Fprintf(a.stdout, "moved %s -> %s\n", pos[1], pos[2])
	return nil
}

func (a *app) cmdChmod(ctx context.Context, cl client.Client, restCfg *rest.Config, ns string, args []string) error {
	fsFlags := flag.NewFlagSet("chmod", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	pos, err := parseFlexibleFlags(fsFlags, args)
	if err != nil {
		return err
	}
	if len(pos) != 3 {
		return usageError{errors.New("chmod requires <target> <mode> <path>")}
	}
	t, err := a.resolve(ctx, cl, ns, pos[0])
	if err != nil {
		return err
	}
	fc, err := a.dataClient(ctx, cl, restCfg, t)
	if err != nil {
		return err
	}
	if err := fc.Chmod(ctx, pos[2], pos[1]); err != nil {
		return err
	}
	if a.jsonOut {
		return a.writeJSON(map[string]any{"path": pos[2], "mode": pos[1]})
	}
	_, _ = fmt.Fprintf(a.stdout, "chmod %s %s\n", pos[1], pos[2])
	return nil
}

func (a *app) cmdAppend(ctx context.Context, cl client.Client, restCfg *rest.Config, ns string, args []string) error {
	fsFlags := flag.NewFlagSet("append", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	filePath := fsFlags.String("file", "-", "local file to append ('-' reads stdin)")
	mkdirs := fsFlags.Bool("mkdirs", true, "create missing parent directories")
	expectedOffset := fsFlags.Int64("expected-offset", -1, "require file size to equal this byte offset before appending")
	ifMatch := fsFlags.String("if-match", "", "only append if ETag matches")
	pos, err := parseFlexibleFlags(fsFlags, args)
	if err != nil {
		return err
	}
	if len(pos) != 2 {
		return usageError{errors.New("append requires <target> <remote-path>")}
	}
	t, err := a.resolve(ctx, cl, ns, pos[0])
	if err != nil {
		return err
	}
	fc, err := a.dataClient(ctx, cl, restCfg, t)
	if err != nil {
		return err
	}
	var src = a.stdin
	if src == nil {
		src = os.Stdin
	}
	if *filePath != "-" {
		f, err := os.Open(*filePath)
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }()
		src = f
	}
	opts := ffsclient.AppendOptions{Mkdirs: *mkdirs, IfMatch: *ifMatch}
	if *expectedOffset >= 0 {
		off := *expectedOffset
		opts.ExpectedOffset = &off
	}
	wr, err := fc.Append(ctx, pos[1], src, opts)
	if err != nil {
		return err
	}
	if a.jsonOut {
		return a.writeJSON(wr)
	}
	_, _ = fmt.Fprintf(a.stdout, "appended %s (size=%d)\n", pos[1], wr.Size)
	return nil
}

func (a *app) cmdRM(ctx context.Context, cl client.Client, restCfg *rest.Config, ns string, args []string) error {
	fsFlags := flag.NewFlagSet("rm", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	recursive := fsFlags.Bool("recursive", false, "remove directories and their contents recursively")
	fsFlags.BoolVar(recursive, "r", false, "remove directories and their contents recursively")
	pos, err := parseFlexibleFlags(fsFlags, args)
	if err != nil {
		return err
	}
	if len(pos) != 2 {
		return usageError{errors.New("rm requires <target> <path>")}
	}
	t, err := a.resolve(ctx, cl, ns, pos[0])
	if err != nil {
		return err
	}
	fc, err := a.dataClient(ctx, cl, restCfg, t)
	if err != nil {
		return err
	}
	if err := fc.Delete(ctx, pos[1], *recursive); err != nil {
		return err
	}
	if a.jsonOut {
		return a.writeJSON(map[string]any{"deleted": pos[1]})
	}
	_, _ = fmt.Fprintf(a.stdout, "deleted %s\n", pos[1])
	return nil
}

func (a *app) cmdRelease(ctx context.Context, cl client.Client, restCfg *rest.Config, ns string, args []string) error {
	fsFlags := flag.NewFlagSet("release", flag.ContinueOnError)
	fsFlags.SetOutput(a.stderr)
	force := fsFlags.Bool("force", false, "force release even if transfers appear active")
	pos, err := parseFlexibleFlags(fsFlags, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return usageError{errors.New("release requires <target>")}
	}
	t, err := a.resolve(ctx, cl, ns, pos[0])
	if err != nil {
		return err
	}
	fc, err := a.dataClient(ctx, cl, restCfg, t)
	if err != nil {
		return err
	}
	rel, err := fc.Release(ctx, *force)
	if err != nil {
		return err
	}
	if a.jsonOut {
		return a.writeJSON(rel)
	}
	if rel.Released {
		_, _ = fmt.Fprintf(a.stdout, "%s/%s backend pod released\n", t.ns, t.nm)
	} else {
		_, _ = fmt.Fprintf(a.stdout, "%s/%s not released (%s)\n", t.ns, t.nm, orDash(rel.Reason))
	}
	return nil
}
