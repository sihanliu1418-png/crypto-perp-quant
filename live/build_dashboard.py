"""把 uPlot（MIT 许可）塞进网页，生成一个不依赖外网的 dashboard.html"""
import sys
src, js, css, out = sys.argv[1:5]
html = open(src, encoding='utf-8').read()
js_txt = open(js, encoding='utf-8').read()
assert '</script' not in js_txt.lower()
notice = '/* uPlot v1.6.31 — MIT License, (c) 2022 Leon Sorokin — https://github.com/leeoniya/uPlot */\n'
html = html.replace('/*__UPLOT_JS__*/', notice + js_txt).replace('/*__UPLOT_CSS__*/', open(css, encoding='utf-8').read())
open(out, 'w', encoding='utf-8').write(html)
print(out, len(html) // 1024, 'KB')
