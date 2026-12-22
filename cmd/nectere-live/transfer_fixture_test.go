package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"image"
	"image/color"
	"image/draw"
	"image/jpeg"
	"os"
	"path/filepath"

	"github.com/WillBeebe/memoria/scene"
)

const transferHistories = 5
const transferViews = 6

type visualItem struct {
	Object, Color string
	X, Y          int
}
type transferView struct {
	Turn   int
	Prompt string
	Truth  scene.Estimate
	Frames [3]string
	Hashes [3]string
}
type transferProbe struct {
	Question string
	Expected string
	Sources  []int
	Kind     string
}
type transferHistory struct {
	ID     int
	Views  []transferView
	Probes []transferProbe
}

var objectNames = []string{"mug", "book", "bottle", "ball", "apple", "box", "bowl"}
var colorNames = []string{"red", "blue", "green", "yellow", "purple", "orange", "teal"}
var pigments = map[string]color.RGBA{
	"red": {209, 47, 51, 255}, "blue": {45, 93, 204, 255}, "green": {43, 145, 65, 255},
	"yellow": {239, 198, 31, 255}, "purple": {131, 57, 184, 255}, "orange": {231, 113, 33, 255}, "teal": {19, 147, 151, 255},
}

func fillRect(img *image.RGBA, x0, y0, x1, y1 int, c color.RGBA) {
	draw.Draw(img, image.Rect(x0, y0, x1, y1), &image.Uniform{C: c}, image.Point{}, draw.Src)
}
func ellipse(img *image.RGBA, x, y, rx, ry int, c color.RGBA) {
	for dy := -ry; dy <= ry; dy++ {
		for dx := -rx; dx <= rx; dx++ {
			if dx*dx*ry*ry+dy*dy*rx*rx <= rx*rx*ry*ry {
				img.SetRGBA(x+dx, y+dy, c)
			}
		}
	}
}
func shade(c color.RGBA, n int) color.RGBA {
	channel := func(v uint8) uint8 { return uint8(max(0, min(255, int(v)+n))) }
	return color.RGBA{channel(c.R), channel(c.G), channel(c.B), 255}
}
func rounded(img *image.RGBA, x, y, w, h, r int, c color.RGBA) {
	fillRect(img, x+r, y, x+w-r, y+h, c)
	fillRect(img, x, y+r, x+w, y+h-r, c)
	for _, corner := range [][2]int{{x + r, y + r}, {x + w - r, y + r}, {x + r, y + h - r}, {x + w - r, y + h - r}} {
		ellipse(img, corner[0], corner[1], r, r, c)
	}
}
func paintItem(img *image.RGBA, v visualItem) {
	x, y, c := v.X, v.Y, pigments[v.Color]
	dark, light := shade(c, -45), shade(c, 33)
	shadow := color.RGBA{199, 192, 181, 255}
	paper := color.RGBA{245, 237, 219, 255}
	background := color.RGBA{237, 232, 221, 255}
	ellipse(img, x, y+48, 57, 12, shadow)
	switch v.Object {
	case "mug":
		ellipse(img, x+38, y, 26, 29, dark)
		ellipse(img, x+39, y, 15, 18, background)
		rounded(img, x-43, y-43, 86, 83, 13, dark)
		rounded(img, x-40, y-41, 79, 78, 12, c)
		ellipse(img, x-1, y-40, 39, 12, light)
		ellipse(img, x-1, y-40, 30, 7, dark)
		fillRect(img, x-31, y-25, x-23, y+24, light)
	case "book":
		rounded(img, x-42, y-49, 84, 91, 4, dark)
		fillRect(img, x-33, y-43, x+40, y+34, paper)
		rounded(img, x-44, y-48, 77, 82, 4, c)
		fillRect(img, x-41, y-46, x-32, y+32, dark)
		fillRect(img, x-23, y-32, x+19, y-28, light)
		fillRect(img, x-23, y-23, x+10, y-19, light)
	case "bottle":
		rounded(img, x-34, y-23, 68, 71, 13, dark)
		rounded(img, x-31, y-23, 62, 68, 12, c)
		rounded(img, x-19, y-48, 38, 32, 8, c)
		rounded(img, x-17, y-55, 34, 13, 4, dark)
		fillRect(img, x-20, y-13, x-14, y+30, light)
		fillRect(img, x-25, y+3, x+25, y+15, light)
	case "ball":
		ellipse(img, x, y, 45, 45, dark)
		ellipse(img, x-3, y-3, 42, 42, c)
		ellipse(img, x-15, y-17, 14, 9, light)
	case "apple":
		ellipse(img, x-17, y+2, 32, 38, dark)
		ellipse(img, x+16, y+2, 32, 38, dark)
		ellipse(img, x-17, y-1, 29, 35, c)
		ellipse(img, x+15, y-1, 29, 35, c)
		fillRect(img, x-3, y-48, x+3, y-29, color.RGBA{102, 63, 34, 255})
		ellipse(img, x+16, y-42, 19, 7, color.RGBA{43, 109, 51, 255})
		ellipse(img, x-28, y-10, 7, 13, light)
	case "box":
		fillRect(img, x-48, y-37, x+45, y+39, dark)
		fillRect(img, x-44, y-29, x+37, y+36, c)
		fillRect(img, x-46, y-39, x+45, y-28, light)
		fillRect(img, x-7, y-39, x+5, y+36, shade(c, 50))
	case "bowl":
		ellipse(img, x, y+3, 51, 38, dark)
		ellipse(img, x, y, 48, 35, c)
		ellipse(img, x, y-13, 52, 20, light)
		ellipse(img, x, y-13, 44, 14, dark)
		ellipse(img, x, y-11, 36, 10, c)
	}
}

func renderFrame(items []visualItem) ([]byte, error) {
	img := image.NewRGBA(image.Rect(0, 0, 640, 360))
	fillRect(img, 0, 0, 640, 360, color.RGBA{237, 232, 221, 255})
	fillRect(img, 0, 0, 640, 190, color.RGBA{231, 226, 216, 255})
	fillRect(img, 0, 190, 640, 193, color.RGBA{209, 203, 189, 255})
	for _, v := range items {
		paintItem(img, v)
	}
	var b bytes.Buffer
	err := jpeg.Encode(&b, img, &jpeg.Options{Quality: 90})
	return b.Bytes(), err
}

func generateTransfer(root string) ([]transferHistory, error) {
	if err := os.Mkdir(filepath.Join(root, "frames"), 0700); err != nil {
		return nil, err
	}
	var histories []transferHistory
	for h := 0; h < transferHistories; h++ {
		history := transferHistory{ID: h + 1}
		for t, k := range []int{0, 1, 0, 2, 1, 3} {
			object := objectNames[(h+k)%len(objectNames)]
			name := colorNames[(2*h+t)%len(colorNames)]
			anchor := objectNames[(h+k+4)%len(objectNames)]
			other := objectNames[(h+k+5)%len(objectNames)]
			moving := t == 1 || t == 3
			positions := [3]int{100, 320, 540}
			index := []int{0, 2, 2, 0, 1, 0}[t]
			if h%2 == 1 {
				index = 2 - index
			}
			position := []string{"left", "center", "right"}[index]
			action := "still"
			if moving {
				action = "moving"
			}
			view := transferView{Turn: t + 1, Truth: scene.Estimate{Object: object, Color: name, Position: position, Action: action}}
			for frame := 0; frame < 3; frame++ {
				var items []visualItem
				if moving {
					view.Prompt = "Which object changes position across the three images? Describe that object, its color and its location in the final image."
					step := frame
					if index == 0 {
						step = 2 - frame
					}
					items = []visualItem{{anchor, colorNames[(2*h+t+2)%7], 150, 107}, {other, colorNames[(2*h+t+4)%7], 490, 107}, {object, name, positions[step], 260}}
				} else if index == 1 {
					view.Prompt = "Which object is between the other two objects? Describe it, its color and its position."
					items = []visualItem{{anchor, colorNames[(2*h+t+2)%7], 100, 170}, {object, name, 320, 170}, {other, colorNames[(2*h+t+4)%7], 540, 170}}
				} else {
					relation := "left"
					otherIndex := 2
					if index == 2 {
						relation = "right"
						otherIndex = 0
					}
					view.Prompt = fmt.Sprintf("What object is immediately to the %s of the %s? Describe the requested object, its color and its position.", relation, anchor)
					items = []visualItem{{object, name, positions[index], 170}, {anchor, colorNames[(2*h+t+2)%7], 320, 170}, {other, colorNames[(2*h+t+4)%7], positions[otherIndex], 170}}
				}
				body, err := renderFrame(items)
				if err != nil {
					return nil, err
				}
				path := fmt.Sprintf("frames/h%d-v%d-f%d.jpg", h+1, t+1, frame+1)
				if err := os.WriteFile(filepath.Join(root, path), body, 0600); err != nil {
					return nil, err
				}
				view.Frames[frame], view.Hashes[frame] = path, fmt.Sprintf("%x", sha256.Sum256(body))
			}
			history.Views = append(history.Views, view)
		}
		v := history.Views
		a, b := v[0].Truth.Object, v[1].Truth.Object
		history.Probes = []transferProbe{
			{"What color was the focus object in observation 2?", v[1].Truth.Color, []int{2}, "direct"},
			{"Which object was the focus in observation 5?", v[4].Truth.Object, []int{5}, "direct"},
			{"Where was the focus object in the final frame of observation 4?", v[3].Truth.Position, []int{4}, "direct"},
			{"Was the focus in observation 1 still or moving?", v[0].Truth.Action, []int{1}, "direct"},
			{fmt.Sprintf("What color was the %s the most recent time it was the focus?", a), v[2].Truth.Color, []int{3}, "lookup"},
			{fmt.Sprintf("Where was the %s in the final frame the first time it was the focus?", b), v[1].Truth.Position, []int{2}, "lookup"},
			{fmt.Sprintf("Which object was the focus immediately after the first time the %s was the focus?", a), v[1].Truth.Object, []int{1, 2}, "join"},
			{fmt.Sprintf("What color was the focus immediately before the most recent time the %s was the focus?", b), v[3].Truth.Color, []int{4, 5}, "join"},
			{"Were the focus objects in observations 2 and 5 in the same position in their final images?", yesNo(v[1].Truth.Position == v[4].Truth.Position), []int{2, 5}, "join"},
			{"What color was the guitar when it was the focus?", "unknown", []int{}, "absent"},
		}
		histories = append(histories, history)
	}
	return histories, nil
}

func yesNo(value bool) string {
	if value {
		return "yes"
	}
	return "no"
}
