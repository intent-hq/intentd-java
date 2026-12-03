import re, json, sys
sys.path.insert(0, __import__('os').environ['TMPDIR'])
from rsconst import parse_str

def parse_init(s, j, known):
    stack = [[]]
    k = j
    while True:
        c = s[k]
        if c == '/' and s[k+1] == '/':
            k = s.index('\n', k); continue
        if c == '"' or (c == 'r' and re.match(r'r#*"', s[k:]) and not (s[k-1].isalnum() or s[k-1] == '_')):
            v, k = parse_str(s, k); stack[-1].append(v); continue
        m = re.match(r'[A-Z][A-Z0-9_]+\b', s[k:])
        if m and not (s[k-1].isalnum() or s[k-1] in '_:'):
            name = m.group(0)
            if name in known: stack[-1].append(known[name])
            k += len(name); continue
        if c in '[(':
            stack.append([]);
        elif c in '])':
            top = stack.pop(); stack[-1].append(top)
        elif c == ';' and len(stack) == 1:
            break
        k += 1
    vals = stack[0]
    return vals[0] if len(vals) == 1 else vals

def consts(path, known):
    s = open(path).read()
    out = {}
    for m in re.finditer(r'(?m)^(?:pub(?:\([a-z]+\))? )?(?:const|static) ([A-Z0-9_]+): ([^=]+)=', s):
        name = m.group(1)
        if 'ToolDef' in m.group(2):
            continue
        v = parse_init(s, m.end(), known)
        known[name] = v
        out[name] = v
    return out

res = {}
known = {}
for p in sys.argv[2:]:
    for k, v in consts(p, known).items():
        res[p[:-3] + '.' + k] = v
json.dump(res, open(sys.argv[1], 'w'), ensure_ascii=False, indent=1)
print(len(res))
