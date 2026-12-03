import re, json, sys

def parse_str(s, i):
    """Parse a Rust string literal starting at s[i]; return (value, end)."""
    if s[i] == 'r':
        j = i + 1
        hashes = 0
        while s[j] == '#':
            hashes += 1; j += 1
        assert s[j] == '"'
        end = s.index('"' + '#' * hashes, j + 1)
        return s[j+1:end], end + 1 + hashes
    assert s[i] == '"'
    out = []
    j = i + 1
    while True:
        c = s[j]
        if c == '"':
            return ''.join(out), j + 1
        if c == '\\':
            n = s[j+1]
            if n == 'n': out.append('\n'); j += 2
            elif n == 't': out.append('\t'); j += 2
            elif n == 'r': out.append('\r'); j += 2
            elif n == '0': out.append('\0'); j += 2
            elif n == '\\': out.append('\\'); j += 2
            elif n == '"': out.append('"'); j += 2
            elif n == "'": out.append("'"); j += 2
            elif n == 'u':
                k = s.index('}', j); out.append(chr(int(s[j+3:k], 16))); j = k + 1
            elif n == 'x':
                out.append(chr(int(s[j+2:j+4], 16))); j += 4
            elif n == '\n':
                j += 2
                while s[j] in ' \t\n\r': j += 1
            else:
                raise ValueError('escape ' + n)
        else:
            out.append(c); j += 1

def strings_in(s, start, end):
    vals = []
    i = start
    while i < end:
        c = s[i]
        if c == '/' and s[i+1] == '/':
            i = s.index('\n', i); continue
        if c == '"' or (c == 'r' and re.match(r'r#*"', s[i:]) and not s[i-1].isalnum() and s[i-1] != '_'):
            v, i = parse_str(s, i); vals.append(v); continue
        i += 1
    return vals

def consts(path):
    s = open(path).read()
    out = {}
    for m in re.finditer(r'(?m)^(?:pub(?:\([a-z]+\))? )?(?:const|static) ([A-Z0-9_]+): ([^=]+)=', s):
        name, ty = m.group(1), m.group(2).strip()
        j = m.end()
        # find the terminating ';' at depth 0 outside strings
        depth = 0; k = j; vals = []
        while True:
            c = s[k]
            if c == '/' and s[k+1] == '/':
                k = s.index('\n', k); continue
            if c == '"' or (c == 'r' and re.match(r'r#*"', s[k:]) and not (s[k-1].isalnum() or s[k-1] == '_')):
                v, k = parse_str(s, k); vals.append(v); continue
            if c in '[({': depth += 1
            elif c in '])}': depth -= 1
            elif c == ';' and depth == 0: break
            k += 1
        if ty in ('&str', "&'static str"):
            if len(vals) == 1: out[name] = vals[0]
        elif vals:
            out[name] = vals
    return out

if __name__ == '__main__':
    res = {}
    for p in sys.argv[2:]:
        for k, v in consts(p).items():
            res[p.rsplit('/', 1)[-1].replace('.rs', '') + '.' + k] = v
    json.dump(res, open(sys.argv[1], 'w'), ensure_ascii=False, indent=1)
    print(len(res))
