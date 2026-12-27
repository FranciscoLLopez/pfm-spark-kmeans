package org.pfm.spark.utils

import java.awt.Desktop
import java.nio.charset.StandardCharsets
import java.nio.file.{ Files, Path, Paths, StandardCopyOption }

/**
 * Writes a scatter plot as a single HTML file that needs no server.
 * Replaces the discontinued Lightning server. Group 0 is used for centroids.
 */
object ScatterPlot {

  def write(file: String, title: String, x: Array[Double], y: Array[Double],
            group: Array[Int], size: Int, refreshSeconds: Int = 0): Path = {
    val target = Paths.get(file).toAbsolutePath
    Files.createDirectories(target.getParent)

    val refresh = if (refreshSeconds > 0) s"""<meta http-equiv="refresh" content="$refreshSeconds">""" else ""
    val html = s"""<!DOCTYPE html>
<html><head><meta charset="utf-8">$refresh<title>$title</title></head>
<body style="font-family:sans-serif;margin:16px;color:#222;background:#fff">
<h1 style="font-size:18px">$title</h1>
<p id="info"></p>
<canvas id="c" width="1000" height="650" style="max-width:100%"></canvas>
<script>
const x=[${x.mkString(",")}],y=[${y.mkString(",")}],g=[${group.mkString(",")}],r=$size/4;
const c=document.getElementById("c"),d=c.getContext("2d"),m=50;
const range=a=>{let lo=Infinity,hi=-Infinity;for(const v of a){if(v<lo)lo=v;if(v>hi)hi=v}return hi>lo?[lo,hi]:[lo-1,lo+1]};
const [x0,x1]=range(x),[y0,y1]=range(y);
const px=v=>m+(v-x0)/(x1-x0)*(c.width-2*m),py=v=>c.height-m-(v-y0)/(y1-y0)*(c.height-2*m);
const color=k=>"hsl("+((k-1)*137.5+210)%360+",65%,45%)";
d.strokeStyle="#999";d.strokeRect(m/2,m/2,c.width-m,c.height-m);
for(let i=0;i<x.length;i++)if(g[i]>0){d.fillStyle=color(g[i]);d.beginPath();d.arc(px(x[i]),py(y[i]),r,0,7);d.fill()}
d.strokeStyle="#000";d.lineWidth=3;
for(let i=0;i<x.length;i++)if(g[i]===0){const a=px(x[i]),b=py(y[i]);d.beginPath();d.moveTo(a-7,b-7);d.lineTo(a+7,b+7);d.moveTo(a+7,b-7);d.lineTo(a-7,b+7);d.stroke()}
d.fillStyle="#222";d.font="14px sans-serif";d.fillText("PC1",c.width/2,c.height-6);d.fillText("PC2",2,18);
document.getElementById("info").textContent=g.filter(k=>k>0).length+" points. Color: cluster. Black crosses: centroids.";
</script></body></html>
"""
    // Write to a temporary file first so the browser never reads half a plot
    val tmp = Files.createTempFile(target.getParent, "plot", ".tmp")
    Files.write(tmp, html.getBytes(StandardCharsets.UTF_8))
    Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING)
    target
  }

  def open(plot: Path): Unit =
    if (Desktop.isDesktopSupported) Desktop.getDesktop.browse(plot.toUri)
}
