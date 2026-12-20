package main

import (
	"bytes"
	"flag"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	covruntime "savescum.dev/cov/runtime"
)

const defaultRuntimeImport = "savescum.dev/cov/runtime"
const runtimeAlias = "_savescumcov"

func fnv1a32(s string) uint32 {
	return covruntime.Fnv1a32(s)
}

func hasForbiddenDirective(doc *ast.CommentGroup) bool {
	if doc == nil {
		return false
	}
	for _, c := range doc.List {
		t := c.Text
		if strings.Contains(t, "//go:nosplit") ||
			strings.Contains(t, "//go:norace") ||
			strings.Contains(t, "//go:cgo_") ||
			strings.Contains(t, "//export ") {
			return true
		}
	}
	return false
}

func makeHitStmt(edgeID uint32) ast.Stmt {
	return &ast.ExprStmt{
		X: &ast.CallExpr{
			Fun: &ast.SelectorExpr{
				X:   ast.NewIdent(runtimeAlias),
				Sel: ast.NewIdent("Hit"),
			},
			Args: []ast.Expr{
				&ast.BasicLit{
					Kind:  token.INT,
					Value: fmt.Sprintf("0x%08x", edgeID),
				},
			},
		},
	}
}

type fileInstrumentor struct {
	relPath    string
	funcName   string
	branchOrd  uint32
	probeCount uint32
}

func (fi *fileInstrumentor) nextEdge(kind string) uint32 {
	fi.branchOrd++
	key := fmt.Sprintf("%s:%s:%s:%d", fi.relPath, fi.funcName, kind, fi.branchOrd)
	fi.probeCount++
	return fnv1a32(key)
}

func (fi *fileInstrumentor) instrumentBlock(block *ast.BlockStmt, kind string) {
	if block == nil {
		return
	}
	fi.instrumentStmtList(block.List)
	probe := makeHitStmt(fi.nextEdge(kind))
	block.List = append([]ast.Stmt{probe}, block.List...)
}

func (fi *fileInstrumentor) instrumentStmtList(stmts []ast.Stmt) {
	for _, stmt := range stmts {
		fi.instrumentStmt(stmt)
	}
}

func (fi *fileInstrumentor) instrumentStmt(stmt ast.Stmt) {
	if stmt == nil {
		return
	}
	switch s := stmt.(type) {
	case *ast.BlockStmt:
		fi.instrumentStmtList(s.List)
	case *ast.IfStmt:
		fi.instrumentBlock(s.Body, "if_then")
		switch e := s.Else.(type) {
		case *ast.BlockStmt:
			fi.instrumentBlock(e, "if_else")
		case *ast.IfStmt:
			fi.instrumentStmt(e)
		}
	case *ast.ForStmt:
		fi.instrumentBlock(s.Body, "for")
	case *ast.RangeStmt:
		fi.instrumentBlock(s.Body, "range")
	case *ast.SwitchStmt:
		if s.Body != nil {
			for _, c := range s.Body.List {
				if cc, ok := c.(*ast.CaseClause); ok {
					fi.instrumentStmtList(cc.Body)
					cc.Body = append([]ast.Stmt{makeHitStmt(fi.nextEdge("switch_case"))}, cc.Body...)
				}
			}
		}
	case *ast.TypeSwitchStmt:
		if s.Body != nil {
			for _, c := range s.Body.List {
				if cc, ok := c.(*ast.CaseClause); ok {
					fi.instrumentStmtList(cc.Body)
					cc.Body = append([]ast.Stmt{makeHitStmt(fi.nextEdge("typeswitch_case"))}, cc.Body...)
				}
			}
		}
	case *ast.SelectStmt:
		if s.Body != nil {
			for _, c := range s.Body.List {
				if cc, ok := c.(*ast.CommClause); ok {
					fi.instrumentStmtList(cc.Body)
					cc.Body = append([]ast.Stmt{makeHitStmt(fi.nextEdge("select_case"))}, cc.Body...)
				}
			}
		}
	case *ast.LabeledStmt:
		fi.instrumentStmt(s.Stmt)
	case *ast.GoStmt:
		ast.Inspect(s.Call, func(n ast.Node) bool {
			if fl, ok := n.(*ast.FuncLit); ok {
				fi.instrumentFuncLit(fl)
				return false
			}
			return true
		})
	case *ast.DeferStmt:
		ast.Inspect(s.Call, func(n ast.Node) bool {
			if fl, ok := n.(*ast.FuncLit); ok {
				fi.instrumentFuncLit(fl)
				return false
			}
			return true
		})
	default:
		ast.Inspect(stmt, func(n ast.Node) bool {
			if fl, ok := n.(*ast.FuncLit); ok {
				fi.instrumentFuncLit(fl)
				return false
			}
			return true
		})
	}
}

func (fi *fileInstrumentor) instrumentFuncLit(fl *ast.FuncLit) {
	if fl == nil || fl.Body == nil {
		return
	}
	prev := fi.funcName
	fi.funcName = prev + "$lit"
	fi.instrumentBlock(fl.Body, "funclit")
	fi.funcName = prev
}

func addImport(file *ast.File, runtimeImport string) {
	spec := &ast.ImportSpec{
		Name: ast.NewIdent(runtimeAlias),
		Path: &ast.BasicLit{
			Kind:  token.STRING,
			Value: fmt.Sprintf("%q", runtimeImport),
		},
	}
	importDecl := &ast.GenDecl{
		Tok:   token.IMPORT,
		Specs: []ast.Spec{spec},
	}
	file.Decls = append([]ast.Decl{importDecl}, file.Decls...)
}

func instrumentSource(src []byte, relPath string, runtimeImport string) ([]byte, uint32, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, relPath, src, parser.ParseComments)
	if err != nil {
		return nil, 0, err
	}
	if file.Name.Name == "C" {
		return src, 0, nil
	}
	quotedRuntimeImport := fmt.Sprintf("%q", runtimeImport)
	for _, imp := range file.Imports {
		if imp.Path != nil && (imp.Path.Value == `"C"` || imp.Path.Value == quotedRuntimeImport) {
			return src, 0, nil
		}
		if imp.Name != nil && imp.Name.Name == runtimeAlias {
			return src, 0, nil
		}
	}

	fi := &fileInstrumentor{relPath: filepath.ToSlash(relPath)}
	for _, decl := range file.Decls {
		fd, ok := decl.(*ast.FuncDecl)
		if !ok || fd.Body == nil || hasForbiddenDirective(fd.Doc) {
			continue
		}
		name := fd.Name.Name
		if fd.Recv != nil && len(fd.Recv.List) > 0 {
			name = "method_" + name
		}
		fi.funcName = name
		fi.branchOrd = 0
		fi.instrumentBlock(fd.Body, "fn")
	}
	if fi.probeCount == 0 {
		return src, 0, nil
	}

	addImport(file, runtimeImport)
	var out bytes.Buffer
	if err := format.Node(&out, fset, file); err != nil {
		return nil, 0, err
	}
	return out.Bytes(), fi.probeCount, nil
}

func runRewrite(args []string) error {
	fsFlags := flag.NewFlagSet("rewrite", flag.ExitOnError)
	root := fsFlags.String("root", ".", "root directory to rewrite in place")
	runtimeImport := fsFlags.String("runtime-pkg", defaultRuntimeImport, "runtime package import path")
	skipCSV := fsFlags.String("skip", "vendor,testdata,.git", "comma-separated directory names to skip")
	if err := fsFlags.Parse(args); err != nil {
		return err
	}

	skipSet := map[string]bool{}
	for _, s := range strings.Split(*skipCSV, ",") {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			skipSet[trimmed] = true
		}
	}

	var filesChanged int
	var totalProbes uint64
	err := filepath.WalkDir(*root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if skipSet[d.Name()] {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
			return nil
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if bytes.Contains(src, []byte("//go:build ignore")) || bytes.Contains(src, []byte("// +build ignore")) {
			return nil
		}
		rel, err := filepath.Rel(*root, path)
		if err != nil {
			rel = path
		}
		rewritten, probes, err := instrumentSource(src, rel, *runtimeImport)
		if err != nil {
			return fmt.Errorf("instrument %s: %w", path, err)
		}
		if probes == 0 {
			return nil
		}
		if err := os.WriteFile(path, rewritten, 0o644); err != nil {
			return err
		}
		filesChanged++
		totalProbes += uint64(probes)
		return nil
	})
	if err != nil {
		return err
	}
	fmt.Printf("savescum-go-cov rewrite: files=%d probes=%d runtime=%s\n", filesChanged, totalProbes, *runtimeImport)
	return nil
}

func runToolexec(args []string) error {
	includePrefix := os.Getenv("SAVESCUM_GO_COV_PREFIX")
	runtimeImport := os.Getenv("SAVESCUM_GO_COV_RUNTIME_PKG")
	if runtimeImport == "" {
		runtimeImport = defaultRuntimeImport
	}
	runtimeArchive := os.Getenv("SAVESCUM_GO_COV_RUNTIME_ARCHIVE")

	if len(args) == 0 {
		return fmt.Errorf("toolexec requires tool path")
	}
	tool := args[0]
	toolArgs := append([]string(nil), args[1:]...)
	base := filepath.Base(tool)

	if base == "compile" && includePrefix != "" && runtimeArchive != "" {
		var pkgPath string
		var importCfgIdx = -1
		for i := 0; i < len(toolArgs); i++ {
			if toolArgs[i] == "-p" && i+1 < len(toolArgs) {
				pkgPath = toolArgs[i+1]
			}
			if toolArgs[i] == "-importcfg" && i+1 < len(toolArgs) {
				importCfgIdx = i + 1
			}
		}
		if pkgPath != "" && (pkgPath == "main" || strings.HasPrefix(pkgPath, includePrefix)) && pkgPath != runtimeImport && importCfgIdx >= 0 {
			tmpDir, err := os.MkdirTemp("", "savescum-toolexec-*")
			if err != nil {
				return err
			}
			defer os.RemoveAll(tmpDir)

			anyProbes := false
			for i := 0; i < len(toolArgs); i++ {
				arg := toolArgs[i]
				if strings.HasSuffix(arg, ".go") && !strings.HasPrefix(arg, "-") {
					src, err := os.ReadFile(arg)
					if err != nil {
						return err
					}
					rel := pkgPath + "/" + filepath.Base(arg)
					rewritten, probes, err := instrumentSource(src, rel, runtimeImport)
					if err != nil {
						return err
					}
					if probes > 0 {
						anyProbes = true
						dst := filepath.Join(tmpDir, fmt.Sprintf("%03d_%s", i, filepath.Base(arg)))
						if err := os.WriteFile(dst, rewritten, 0o644); err != nil {
							return err
						}
						toolArgs[i] = dst
					}
				}
			}
			if anyProbes {
				cfgBytes, err := os.ReadFile(toolArgs[importCfgIdx])
				if err != nil {
					return err
				}
				entry := fmt.Sprintf("packagefile %s=%s\n", runtimeImport, runtimeArchive)
				if !strings.Contains(string(cfgBytes), "packagefile "+runtimeImport+"=") {
					cfgBytes = append(cfgBytes, []byte(entry)...)
					newCfg := filepath.Join(tmpDir, "importcfg")
					if err := os.WriteFile(newCfg, cfgBytes, 0o644); err != nil {
						return err
					}
					toolArgs[importCfgIdx] = newCfg
				}
			}
		}
	}

	if base == "link" && runtimeArchive != "" {
		for i := 0; i < len(toolArgs); i++ {
			if toolArgs[i] == "-importcfg" && i+1 < len(toolArgs) {
				cfgBytes, err := os.ReadFile(toolArgs[i+1])
				if err != nil {
					return err
				}
				if !strings.Contains(string(cfgBytes), "packagefile "+runtimeImport+"=") {
					tmpDir, err := os.MkdirTemp("", "savescum-toolexec-link-*")
					if err != nil {
						return err
					}
					defer os.RemoveAll(tmpDir)
					entry := fmt.Sprintf("packagefile %s=%s\n", runtimeImport, runtimeArchive)
					cfgBytes = append(cfgBytes, []byte(entry)...)
					newCfg := filepath.Join(tmpDir, "importcfg.link")
					if err := os.WriteFile(newCfg, cfgBytes, 0o644); err != nil {
						return err
					}
					toolArgs[i+1] = newCfg
				}
				break
			}
		}
	}

	cmd := exec.Command(tool, toolArgs...)
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "usage: savescum-go-cov <rewrite|toolexec> [args...]\n")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "rewrite":
		err = runRewrite(os.Args[2:])
	case "toolexec":
		err = runToolexec(os.Args[2:])
	default:
		err = runToolexec(os.Args[1:])
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "savescum-go-cov: %v\n", err)
		os.Exit(1)
	}
}
