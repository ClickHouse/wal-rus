#!/usr/bin/awk -f
# Adapted from ClickHouse/walshadow
# Fail when src/ library files depend on each other in a cycle
# Reads .rs paths on stdin: find src -name '*.rs' | awk -f ci/module_cycles.awk
# Nodes exclude binaries and `#[cfg(test)] mod` files. An edge
# runs to the file defining an item that non-test code names through a path,
# `use` or macro, following re-exports to their source. `use m::*` also points
# at `m`. Uses through `.field` or `.method()` are invisible, code usually names
# their type elsewhere

{ path[++np] = $0 }
/(^|\/)lib\.rs$/ && (root == "" || length($0) - 6 < length(root)) { root = substr($0, 1, length($0) - 6) }

END {
	for (i = 1; i <= np; i++) {
		m = substr(path[i], length(root) + 1)
		if (m ~ /^bin\// || m == "main.rs") continue
		sub(/\.rs$/, "", m); sub(/(^|\/)(mod|lib)$/, "", m); gsub(/\//, "::", m)
		m = m == "" ? "crate" : "crate::" m
		file[m] = path[i]; mods[++nm] = m
	}
	sort(mods, nm)
	for (i = 1; i <= nm; i++) scan(file[mods[i]], mods[i])
	for (i = 1; i <= nref; i++) {
		split(ref[i], r, SUBSEP)
		if (!testonly(r[1])) link(r[1], r[2], r[3], r[4])
	}
	for (i = 1; i <= nm; i++) if (!(mods[i] in idx) && !testonly(mods[i])) visit(mods[i])
	report()
}

function sort(a, n,   i, j, x) {
	for (i = 2; i <= n; i++) {
		x = a[i]
		for (j = i - 1; j && a[j] > x; j--) a[j + 1] = a[j]
		a[j + 1] = x
	}
}

function parent(m) { sub(/::[A-Za-z0-9_]+$/, "", m); return m }

function testonly(m) {
	for (; m != "crate"; m = parent(m)) if (m in testmod) return 1
	return 0
}

# Blank comments, string and char literals and `#[cfg(test)]` items, then pass
# each line to refs
function scan(p, mod,   line, o, st, depth, quote, c) {
	st = 0; skip = 0; inuse = 0; mexport = 0; braces = 0; nin = 0
	while ((getline line < p) > 0) {
		o = ""
		while (line != "") {
			if (st == 1) {
				if (!match(line, /\/\*|\*\//)) break
				depth += substr(line, RSTART, 2) == "/*" ? 1 : -1
				line = substr(line, RSTART + 2)
				if (!depth) { st = 0; o = o " " }
			} else if (st == 2) {
				if (!match(line, /\\.?|"/)) break
				if (substr(line, RSTART, 1) == "\"") { st = 0; o = o "\"\"" }
				line = substr(line, RSTART + RLENGTH)
			} else if (st == 3) {
				if (!(c = index(line, quote))) break
				line = substr(line, c + length(quote)); st = 0; o = o "\"\""
			} else {
				if (!match(line, /\/[\/*]|["']/)) { o = o line; break }
				o = o substr(line, 1, RSTART - 1); line = substr(line, RSTART)
				c = substr(line, 1, 1)
				if (c == "/") {
					if (substr(line, 2, 1) == "/") break
					st = 1; depth = 1; line = substr(line, 3)
				} else if (c == "\"") {
					if (match(o, /(^|[^A-Za-z0-9_])b?r#*$/)) {
						match(o, /#*$/); quote = "\"" substr(o, RSTART); st = 3
					} else st = 2
					line = substr(line, 2)
				} else if (match(line, /^'(\\.[^']*|[^\\'])'/)) {
					o = o "' '"; line = substr(line, RLENGTH + 1)
				} else { o = o c; line = substr(line, 2) }
			}
		}
		refs(untest(o, mod), mod)
	}
	close(p)
}

# A skipped `mod name;` makes that whole file test-only
function untest(o, mod,   r, t) {
	r = ""
	while (o != "") {
		if (!skip) {
			if (!(t = index(o, "#[cfg(test)]"))) return r o
			r = r substr(o, 1, t - 1); o = substr(o, t + 12); skip = 1; sdepth = 0; skipped = ""
		} else {
			if (!match(o, /[{};]/)) { skipped = skipped " " o; break }
			t = substr(o, RSTART, 1); skipped = skipped " " substr(o, 1, RSTART - 1); o = substr(o, RSTART + 1)
			if (t == "{") sdepth++
			else if (t == ";") {
				if (!sdepth) {
					skip = 0; gsub(/#\[[^]]*\]/, "", skipped)
					if (match(skipped, /^[ \t]*(pub(\([^)]*\))?[ \t]+)?mod[ \t]+[A-Za-z0-9_]+[ \t]*$/)) {
						t = skipped; sub(/[ \t]*$/, "", t); sub(/.*[ \t]/, "", t); testmod[mod "::" t]
					}
				}
			} else if (!--sdepth) skip = 0
		}
	}
	return r
}

# Record definitions, `use` leaves, paths and macro calls of one line. A
# reference resolves once every file's imports are known. `sc` names the inline
# `mod x { }` the line starts in
function refs(o, mod,   sc, rest, t, n, i, u, l, code) {
	sc = mod
	for (i = 1; i <= nin; i++) sc = sc "::" inname[i]
	if (index(o, "#[macro_export]")) mexport = 1
	rest = o
	while (match(rest, /(^|[^A-Za-z0-9_])(fn|struct|enum|union|trait|type|const|static|mod|macro_rules!)[ \t]+(mut[ \t]+)?[A-Za-z_][A-Za-z0-9_]*/)) {
		t = substr(rest, RSTART, RLENGTH); sub(/.*[ \t!]/, "", t)
		if (t ~ /^(fn|unsafe|async|extern)$/) { rest = substr(rest, RSTART + RLENGTH - length(t)); continue }
		def[mod, t]; def[sc, t]
		if (substr(rest, RSTART, RLENGTH) ~ /macro_rules!/) {
			if (mexport) exported[t] = mod
			else textual[mod, t]
			mexport = 0
		}
		rest = substr(rest, RSTART + RLENGTH)
	}
	rest = o
	while (match(rest, /[{}]|(^|[^A-Za-z0-9_])mod[ \t]+[A-Za-z_][A-Za-z0-9_]*[ \t]*[{]/)) {
		t = substr(rest, RSTART, RLENGTH); rest = substr(rest, RSTART + RLENGTH)
		if (t == "}") { if (nin && indepth[nin] == braces) nin--; braces-- }
		else if (++braces && t != "{") {
			sub(/^[^A-Za-z_]?mod[ \t]+/, "", t); sub(/[ \t]*[{]$/, "", t)
			inname[++nin] = t; indepth[nin] = braces
		}
	}
	code = ""
	while (o != "") {
		if (!inuse) {
			if (!match(o, /(^|[^A-Za-z0-9_])use[ \t]/)) { code = code " " o; break }
			code = code " " substr(o, 1, RSTART - 1); o = substr(o, RSTART + RLENGTH); inuse = 1; tree = ""
		}
		if (!(t = index(o, ";"))) { tree = tree " " o; break }
		tree = tree " " substr(o, 1, t - 1); o = substr(o, t + 1); inuse = 0
		n = expand(tree, u, l)
		for (i = 1; i <= n; i++) {
			if (l[i] == "*") globs[sc, ++nglob[sc]] = u[i]
			else if (l[i] != "_") imp[sc, l[i]] = u[i]
			ref[++nref] = mod SUBSEP sc SUBSEP (l[i] == "*" ? "*" : "use") SUBSEP u[i]
		}
	}
	rest = code
	while (match(rest, /(^|[^A-Za-z0-9_:$])[A-Za-z_][A-Za-z0-9_]*(::[A-Za-z_][A-Za-z0-9_]*)+!?/)) {
		t = substr(rest, RSTART, RLENGTH); sub(/^[^A-Za-z_]/, "", t)
		ref[++nref] = mod SUBSEP sc SUBSEP (sub(/!$/, "", t) ? "!" : "path") SUBSEP t
		rest = substr(rest, RSTART + RLENGTH)
	}
	while (match(code, /(^|[^A-Za-z0-9_:$])[A-Za-z_][A-Za-z0-9_]*![ \t]*[([{]/)) {
		t = substr(code, RSTART, RLENGTH); sub(/^[^A-Za-z_]/, "", t); sub(/!.*/, "", t)
		ref[++nref] = mod SUBSEP sc SUBSEP "!" SUBSEP t
		code = substr(code, RSTART + RLENGTH)
	}
}

# `a::{b, c::{d, e as f}, g::*, self}` to paths in u and local names in l:
# a::b b, a::c::d d, a::c::e f, a::g *, a a
function expand(tree, u, l,   n, sp, stk, cur, tok, as) {
	n = 0; sp = 1; stk[1] = ""; cur = ""; as = ""
	while (match(tree, /[{},*]|[A-Za-z0-9_:]+/)) {
		tok = substr(tree, RSTART, RLENGTH); tree = substr(tree, RSTART + RLENGTH)
		if (tok == "{") { sp++; stk[sp] = stk[sp - 1] cur; cur = "" }
		else if (tok == "}" || tok == ",") {
			n = leaf(stk[sp] cur, as, u, l, n); cur = ""; as = ""
			if (tok == "}") sp--
		} else if (tok == "as") as = tok
		else if (as == "as") as = tok
		else cur = cur tok
	}
	return leaf(stk[sp] cur, as, u, l, n)
}

function leaf(p, as, u, l, n) {
	if (p == "" || p ~ /::$/) return n
	sub(/::self$/, "", p); u[++n] = p
	if (p ~ /\*$/) { sub(/::\*$/, "", u[n]); l[n] = "*" }
	else if (as != "" && as != "as") l[n] = as
	else { l[n] = p; sub(/.*::/, "", l[n]) }
	return n
}

# Path written in `mod` to an absolute `crate::` path, "" outside this crate
function absolute(mod, p, d,   first, rest, i, k, q) {
	if (d > 16) return ""
	i = index(p, "::"); first = i ? substr(p, 1, i - 1) : p; rest = i ? substr(p, i) : ""
	if (first == "crate") return p
	if (first == "self") return mod rest
	if (first == "super") return absolute(parent(mod), "self" rest, d + 1)
	if ((mod "::" first) in file || (mod, first) in def) return mod "::" p
	if ((mod, first) in imp) return (q = absolute(mod, imp[mod, first], d + 1)) == "" ? "" : q rest
	for (k = 1; k <= nglob[mod]; k++)
		if ((q = absolute(mod, globs[mod, k], d + 1)) != "" && locate(q "::" first, d + 1) != "" && !lguess) return q "::" p
	return ""
}

# File defining what absolute path `p` names, with `lmod` set when that is a
# module rather than an item in it. An unknown item, eg one a macro generates,
# falls to its module with `lguess` set
function locate(p, d,   n, seg, i, cur, s, q, k) {
	lmod = lguess = 0
	if (p == "" || d > 16) return ""
	n = split(p, seg, "::"); cur = seg[1]
	for (i = 2; i <= n; i++) {
		s = seg[i]
		if ((cur "::" s) in file) { cur = cur "::" s; continue }
		if ((cur, s) in def) { lmod = 0; return cur }
		q = ""
		if ((cur, s) in imp) q = locate(absolute(cur, imp[cur, s], d + 1), d + 1)
		for (k = 1; q == "" && k <= nglob[cur]; k++)
			if ((q = absolute(cur, globs[cur, k], d + 1)) != "") q = locate(q "::" s, d + 1)
		if (q == "") {
			lmod = 0
			if (cur == "crate" && s in exported) return exported[s]
			if ((cur, s) in imp) return ""
			lguess = 1
			return cur
		}
		if (!lmod) return q
		cur = q
	}
	lmod = 1
	return cur
}

# Edge from file `mod` for what `p`, written in scope `sc`, names
function link(mod, sc, kind, p,   t, a, name) {
	name = p; sub(/.*::/, "", name)
	if (kind == "!" && p !~ /::/) {
		if ((sc, p) in imp) return link(mod, sc, "use", imp[sc, p])
		if (p in exported) t = exported[p]
		else for (a = mod; t == ""; a = parent(a)) {
			if ((a, p) in textual) t = a
			if (a == "crate") break
		}
	} else if (kind == "!" && p ~ /^crate::[A-Za-z0-9_]+$/ && name in exported) t = exported[name]
	else {
		t = locate(absolute(sc, p, 0), 0)
		if (lmod && (kind != "*" || index(mod "::", t "::") == 1)) return
		if (kind == "*") name = "*"
	}
	if (t == "" || t == mod) return
	if (!((mod, t) in syms)) { adj[mod, ++nadj[mod]] = t; syms[mod, t] = "" }
	if (index(" " syms[mod, t] " ", " " name " ") == 0)
		syms[mod, t] = syms[mod, t] (syms[mod, t] == "" ? "" : " ") name
}

function visit(v,   k, w, c) {
	idx[v] = low[v] = nidx++
	tstk[++tsp] = v; on[v] = 1
	for (k = 1; k <= nadj[v]; k++) {
		w = adj[v, k]
		if (!(w in idx)) { visit(w); if (low[w] < low[v]) low[v] = low[w] }
		else if (on[w] && idx[w] < low[v]) low[v] = idx[w]
	}
	if (low[v] != idx[v]) return
	c = ++ncomp; compn[c] = 0
	do { w = tstk[tsp--]; on[w] = 0; comp[c, ++compn[c]] = w } while (w != v)
}

function show(m) { sub(/^crate::/, "", m); return m }

function report(   c, i, j, k, l, m, b, line, order, members, n, s, sy, ns) {
	n = 0
	for (c = 1; c <= ncomp; c++) if (compn[c] > 1) order[++n] = c
	for (i = 2; i <= n; i++) {
		c = order[i]
		for (j = i - 1; j && compn[order[j]] < compn[c]; j--) order[j + 1] = order[j]
		order[j + 1] = c
	}
	for (i = 1; i <= n; i++) {
		c = order[i]; m = compn[c]
		split("", members); split("", line)
		for (j = 1; j <= m; j++) { line[j] = comp[c, j]; members[comp[c, j]] }
		sort(line, m)
		s = ""; for (j = 1; j <= m; j++) s = s " " show(line[j])
		print "cycle of " m " files:" s
		for (j = 1; j <= m; j++)
			for (k = 1; k <= nadj[line[j]]; k++) {
				b = adj[line[j], k]
				if (!(b in members)) continue
				ns = split(syms[line[j], b], sy, " "); sort(sy, ns)
				s = sy[1]; for (l = 2; l <= ns && l <= 4; l++) s = s ", " sy[l]
				print "  " show(line[j]) " -> " show(b) " (" s ")"
			}
	}
	if (n) {
		print "Move shared items into a module both sides can depend on"
		exit 1
	}
}
