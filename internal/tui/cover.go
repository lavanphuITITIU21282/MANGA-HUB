package tui

import (
	"hash/fnv"
	"image"
	"image/color"
	_ "image/jpeg"
	_ "image/png"
	"math"
	"os"
	"path/filepath"
	"strings"

	"mangahub/internal/protocol"
)

// loadOrGenerateCover loads an optional local image from data/covers/<id>.(png|jpg|jpeg)
// or generates a crisp procedural 32x40 pixel-art manga cover when no local file is present.
func loadOrGenerateCover(m protocol.MangaDTO) image.Image {
	for _, ext := range []string{".png", ".jpg", ".jpeg"} {
		path := filepath.Join("data", "covers", m.ID+ext)
		if f, err := os.Open(path); err == nil {
			img, _, decErr := image.Decode(f)
			_ = f.Close()
			if decErr == nil && img != nil {
				return img
			}
		}
	}
	return generatePixelCover(m)
}

func generatePixelCover(m protocol.MangaDTO) image.Image {
	const w, h = 32, 40
	img := image.NewRGBA(image.Rect(0, 0, w, h))

	topCol, botCol, accent, secondary := paletteForManga(m)
	fillGradient(img, topCol, botCol)

	switch m.ID {
	case "one-piece":
		drawOnePieceCover(img)
	case "berserk":
		drawBerserkCover(img)
	case "dragon-ball":
		drawDragonBallCover(img)
	case "death-note":
		drawDeathNoteCover(img)
	case "attack-on-titan":
		drawAttackOnTitanCover(img)
	case "frieren":
		drawFrierenCover(img)
	case "naruto":
		drawNarutoCover(img)
	case "chainsaw-man":
		drawChainsawManCover(img)
	case "uzumaki":
		drawUzumakiCover(img)
	default:
		drawGenreMotif(img, m, accent, secondary)
	}

	// Draw subtle manga book spine on the left and clean frame border.
	spine := color.RGBA{R: 20, G: 22, B: 30, A: 255}
	highlight := color.RGBA{R: 245, G: 245, B: 250, A: 255}
	for y := 0; y < h; y++ {
		img.SetRGBA(0, y, spine)
		img.SetRGBA(1, y, spine)
		img.SetRGBA(2, y, blend(img.RGBAAt(2, y), highlight, 0.35))
		img.SetRGBA(w-1, y, spine)
	}
	for x := 0; x < w; x++ {
		img.SetRGBA(x, 0, spine)
		img.SetRGBA(x, h-1, spine)
	}
	return img
}

func drawOnePieceCover(img *image.RGBA) {
	fillGradient(img, color.RGBA{30, 144, 255, 255}, color.RGBA{135, 206, 250, 255})
	// Ocean waves at bottom.
	for y := 28; y < 39; y++ {
		for x := 2; x < 31; x++ {
			wave := int(math.Sin(float64(x)*0.6+float64(y)*0.3) * 1.5)
			if y+wave >= 29 {
				c := color.RGBA{10, 75, 165, 255}
				if (x+y)%5 == 0 && y < 32 {
					c = color.RGBA{225, 245, 255, 255}
				}
				img.SetRGBA(x, y, c)
			}
		}
	}
	// Iconic Straw Hat dome + crimson ribbon + brim.
	straw := color.RGBA{252, 211, 77, 255}
	strawDark := color.RGBA{217, 155, 38, 255}
	ribbon := color.RGBA{220, 38, 38, 255}
	for y := 10; y <= 18; y++ {
		for x := 9; x <= 23; x++ {
			dx, dy := float64(x-16), float64(y-18)
			if dx*dx/49.0+dy*dy/64.0 <= 1.0 {
				img.SetRGBA(x, y, straw)
			}
		}
	}
	fillRect(img, 9, 16, 23, 18, ribbon)
	fillRect(img, 5, 19, 27, 21, straw)
	fillRect(img, 6, 21, 26, 22, strawDark)
}

func drawBerserkCover(img *image.RGBA) {
	fillGradient(img, color.RGBA{12, 6, 14, 255}, color.RGBA{65, 10, 18, 255})
	// Blood Eclipse ring.
	fillCircle(img, 16, 13, 8, color.RGBA{220, 38, 38, 255})
	fillCircle(img, 16, 13, 6, color.RGBA{10, 5, 10, 255})
	// Giant Dragonslayer blade.
	steel := color.RGBA{195, 205, 215, 255}
	edge := color.RGBA{240, 245, 255, 255}
	darkSteel := color.RGBA{95, 105, 118, 255}
	fillRect(img, 14, 15, 18, 33, steel)
	fillRect(img, 14, 15, 15, 33, edge)
	fillRect(img, 18, 15, 19, 33, darkSteel)
	fillRect(img, 11, 33, 21, 34, darkSteel)
	fillRect(img, 15, 35, 17, 38, color.RGBA{120, 60, 40, 255})
}

func drawDragonBallCover(img *image.RGBA) {
	fillGradient(img, color.RGBA{255, 120, 20, 255}, color.RGBA{253, 224, 71, 255})
	fillCircle(img, 16, 20, 10, color.RGBA{249, 115, 22, 255})
	fillCircle(img, 13, 15, 3, color.RGBA{254, 240, 138, 255})
	star := color.RGBA{220, 38, 38, 255}
	for _, pt := range [][2]int{{13, 18}, {19, 18}, {13, 23}, {19, 23}} {
		fillRect(img, pt[0], pt[1], pt[0]+1, pt[1]+1, star)
	}
}

func drawDeathNoteCover(img *image.RGBA) {
	fillGradient(img, color.RGBA{12, 12, 16, 255}, color.RGBA{28, 28, 36, 255})
	// Crimson apple & silver cross.
	silver := color.RGBA{226, 232, 240, 255}
	fillRect(img, 15, 6, 17, 16, silver)
	fillRect(img, 11, 9, 21, 11, silver)
	fillCircle(img, 16, 27, 6, color.RGBA{220, 38, 38, 255})
	fillCircle(img, 14, 25, 2, color.RGBA{252, 165, 165, 255})
	fillRect(img, 16, 19, 17, 21, color.RGBA{120, 72, 32, 255})
}

func drawAttackOnTitanCover(img *image.RGBA) {
	fillGradient(img, color.RGBA{127, 29, 29, 255}, color.RGBA{245, 158, 11, 255})
	// Glowing lightning bolt.
	bolt := color.RGBA{254, 240, 138, 255}
	for i := 0; i < 14; i++ {
		x := 18 - (i % 3)
		img.SetRGBA(x, 4+i, bolt)
		img.SetRGBA(x+1, 4+i, bolt)
	}
	// Towering Wall Maria.
	wall := color.RGBA{71, 85, 105, 255}
	wallDark := color.RGBA{30, 41, 59, 255}
	fillRect(img, 2, 20, 30, 38, wall)
	for x := 3; x < 30; x += 4 {
		fillRect(img, x, 17, x+2, 20, wall)
	}
	for y := 23; y < 38; y += 4 {
		fillRect(img, 2, y, 30, y, wallDark)
	}
}

func drawFrierenCover(img *image.RGBA) {
	fillGradient(img, color.RGBA{15, 23, 66, 255}, color.RGBA{49, 46, 129, 255})
	// Starry sky + crescent moon + glowing cyan staff crystal.
	star := color.RGBA{224, 242, 254, 255}
	for _, pt := range [][2]int{{6, 6}, {25, 8}, {9, 15}, {24, 18}, {7, 26}} {
		img.SetRGBA(pt[0], pt[1], star)
	}
	fillCircle(img, 21, 11, 5, color.RGBA{241, 245, 249, 255})
	fillCircle(img, 23, 10, 4, color.RGBA{22, 30, 82, 255})
	// Mage staff.
	fillRect(img, 14, 16, 15, 37, color.RGBA{180, 130, 75, 255})
	fillCircle(img, 14, 16, 3, color.RGBA{56, 189, 248, 255})
	fillCircle(img, 14, 16, 1, color.RGBA{224, 242, 254, 255})
}

func drawNarutoCover(img *image.RGBA) {
	fillGradient(img, color.RGBA{234, 88, 12, 255}, color.RGBA{251, 191, 36, 255})
	// Headband + metallic plate + spiral leaf dot.
	fillRect(img, 2, 16, 30, 23, color.RGBA{30, 41, 59, 255})
	fillRect(img, 8, 17, 24, 22, color.RGBA{203, 213, 225, 255})
	fillCircle(img, 16, 19, 2, color.RGBA{51, 65, 85, 255})
}

func drawChainsawManCover(img *image.RGBA) {
	fillGradient(img, color.RGBA{250, 204, 21, 255}, color.RGBA{249, 115, 22, 255})
	// Bold black hazard stripes + crimson chainsaw blade.
	blk := color.RGBA{17, 24, 39, 255}
	red := color.RGBA{220, 38, 38, 255}
	steel := color.RGBA{226, 232, 240, 255}
	fillRect(img, 2, 30, 30, 38, blk)
	fillRect(img, 11, 7, 21, 25, steel)
	fillRect(img, 13, 9, 19, 25, red)
	for y := 8; y <= 24; y += 3 {
		img.SetRGBA(10, y, blk)
		img.SetRGBA(22, y, blk)
	}
}

func drawUzumakiCover(img *image.RGBA) {
	fillGradient(img, color.RGBA{24, 16, 40, 255}, color.RGBA{59, 7, 100, 255})
	white := color.RGBA{248, 250, 252, 255}
	for t := 0.0; t < 24.0; t += 0.12 {
		r := t * 0.48
		x := int(math.Round(16.0 + r*math.Cos(t)))
		y := int(math.Round(20.0 + r*math.Sin(t)))
		if x >= 3 && x < 30 && y >= 2 && y < 38 {
			img.SetRGBA(x, y, white)
		}
	}
}

func drawGenreMotif(img *image.RGBA, m protocol.MangaDTO, accent, secondary color.RGBA) {
	seed := hashID(m.ID)
	genreStr := strings.ToLower(strings.Join(m.Genres, " "))

	switch {
	case strings.Contains(genreStr, "sci-fi"):
		// Neon cyberpunk skyline.
		for x := 3; x < 30; x += 4 {
			bh := 10 + int((seed+uint32(x)*7)%16)
			fillRect(img, x, 38-bh, x+3, 38, color.RGBA{15, 23, 42, 255})
			for wy := 38 - bh + 2; wy < 37; wy += 3 {
				if (uint32(x+wy)+seed)%2 == 0 {
					img.SetRGBA(x+1, wy, accent)
				}
			}
		}
		fillCircle(img, 22, 10, 4, secondary)

	case strings.Contains(genreStr, "sports"):
		// Stadium arc + vibrant ball emblem.
		fillRect(img, 2, 28, 30, 38, secondary)
		fillCircle(img, 16, 18, 7, accent)
		fillRect(img, 9, 18, 23, 18, color.RGBA{255, 255, 255, 255})
		fillRect(img, 16, 11, 16, 25, color.RGBA{255, 255, 255, 255})

	case strings.Contains(genreStr, "horror"), strings.Contains(genreStr, "mystery"):
		// Eerie moon + silhouette spire.
		fillCircle(img, 16, 13, 6, accent)
		fillRect(img, 13, 21, 19, 38, color.RGBA{12, 12, 18, 255})
		fillRect(img, 15, 16, 17, 21, color.RGBA{12, 12, 18, 255})

	default:
		// Stylized sun/moon + layered mountain horizon + emblem diamond.
		cx := 10 + int(seed%13)
		fillCircle(img, cx, 11, 5, accent)
		for x := 2; x < 31; x++ {
			mh := 26 + int(math.Abs(math.Sin(float64(x)*0.22+float64(seed%7)))*8)
			for y := mh; y < 39; y++ {
				img.SetRGBA(x, y, secondary)
			}
		}
		for dy := -4; dy <= 4; dy++ {
			span := 4 - int(math.Abs(float64(dy)))
			for dx := -span; dx <= span; dx++ {
				img.SetRGBA(16+dx, 22+dy, accent)
			}
		}
	}
}

func paletteForManga(m protocol.MangaDTO) (top, bot, accent, secondary color.RGBA) {
	g := strings.ToLower(strings.Join(m.Genres, " "))
	switch {
	case strings.Contains(g, "sci-fi"):
		return color.RGBA{17, 24, 65, 255}, color.RGBA{88, 28, 135, 255}, color.RGBA{34, 211, 238, 255}, color.RGBA{244, 114, 182, 255}
	case strings.Contains(g, "horror"):
		return color.RGBA{18, 10, 22, 255}, color.RGBA{90, 16, 30, 255}, color.RGBA{248, 113, 113, 255}, color.RGBA{30, 20, 35, 255}
	case strings.Contains(g, "sports"):
		return color.RGBA{14, 116, 144, 255}, color.RGBA{56, 189, 248, 255}, color.RGBA{250, 204, 21, 255}, color.RGBA{22, 101, 52, 255}
	case strings.Contains(g, "slice of life"), strings.Contains(g, "comedy"):
		return color.RGBA{56, 189, 248, 255}, color.RGBA{167, 243, 208, 255}, color.RGBA{251, 146, 60, 255}, color.RGBA{21, 128, 61, 255}
	case strings.Contains(g, "mystery"):
		return color.RGBA{15, 23, 42, 255}, color.RGBA{51, 65, 85, 255}, color.RGBA{251, 191, 36, 255}, color.RGBA{30, 41, 59, 255}
	case strings.Contains(g, "fantasy"):
		return color.RGBA{30, 27, 75, 255}, color.RGBA{109, 40, 217, 255}, color.RGBA{253, 224, 71, 255}, color.RGBA{15, 118, 110, 255}
	default:
		return color.RGBA{153, 27, 27, 255}, color.RGBA{234, 88, 12, 255}, color.RGBA{254, 240, 138, 255}, color.RGBA{30, 27, 45, 255}
	}
}

func fillGradient(img *image.RGBA, top, bot color.RGBA) {
	b := img.Bounds()
	h := float64(b.Dy() - 1)
	for y := b.Min.Y; y < b.Max.Y; y++ {
		t := float64(y-b.Min.Y) / h
		c := blend(top, bot, t)
		for x := b.Min.X; x < b.Max.X; x++ {
			img.SetRGBA(x, y, c)
		}
	}
}

func fillRect(img *image.RGBA, x0, y0, x1, y1 int, c color.RGBA) {
	b := img.Bounds()
	for y := y0; y <= y1; y++ {
		if y < b.Min.Y || y >= b.Max.Y {
			continue
		}
		for x := x0; x <= x1; x++ {
			if x < b.Min.X || x >= b.Max.X {
				continue
			}
			img.SetRGBA(x, y, c)
		}
	}
}

func fillCircle(img *image.RGBA, cx, cy, r int, c color.RGBA) {
	if c.A == 0 {
		return
	}
	b := img.Bounds()
	r2 := r * r
	for y := cy - r; y <= cy+r; y++ {
		if y < b.Min.Y || y >= b.Max.Y {
			continue
		}
		for x := cx - r; x <= cx+r; x++ {
			if x < b.Min.X || x >= b.Max.X {
				continue
			}
			dx, dy := x-cx, y-cy
			if dx*dx+dy*dy <= r2 {
				img.SetRGBA(x, y, c)
			}
		}
	}
}

func blend(a, b color.RGBA, t float64) color.RGBA {
	return color.RGBA{
		R: uint8(float64(a.R)*(1-t) + float64(b.R)*t),
		G: uint8(float64(a.G)*(1-t) + float64(b.G)*t),
		B: uint8(float64(a.B)*(1-t) + float64(b.B)*t),
		A: 255,
	}
}

func hashID(id string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))
	return h.Sum32()
}
