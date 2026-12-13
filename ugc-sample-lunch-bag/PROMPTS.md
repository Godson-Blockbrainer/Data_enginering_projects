# AI UGC sample: reusable silicone sandwich bag

**This is a practice sample made with the ai-ugc skill.** The product, the person and the moment are all made up. The product has no brand name, so it can't clash with a real one. Swap in your real product, your real facts and a real product photo before you use it.

**Rules kept:** no results, numbers or reviews. The only product facts used are what it does: you fill it, seal it, wash it and use it again.

---

## 1. Brief (made up)

| | |
|---|---|
| Product | A reusable silicone sandwich bag with a press seal. You wash it and use it again |
| Who it's for | A dad, about 38, who packs his kid's school lunch every morning |
| The moment | 7 a.m., packing the lunchbox, and the box of plastic sandwich bags is empty |
| On screen | The bag in his hand, with a sandwich inside. He presses the seal shut |
| Length | 10 seconds, about 30 words |
| Research | One online example found. See section 8 |

---

## 2. Scripts (10 seconds each)

**Version A** (29 words). **Picked for the video prompt.** It has a clear action on each beat.
> Okay, so every morning I used to run out of sandwich bags. Like, every single morning. Now I just use these. Fill it, seal it, wash it tonight. Done.

**Version B** (28 words)
> Quick lunchbox thing. You know that moment you reach for a sandwich bag and the box is empty? Yeah. Switched to these. I just wash them at night.

**Version C** (26 words)
> So my kid asked why we never have sandwich bags. Fair question, honestly. Now we just have these. Fill, seal, and I wash them after dinner.

---

## 3. Character photo (Nano Banana 3)

Generate a few and keep only one. Save it as `char_dad_master.jpg`.

```
A frame from a real phone video, front camera, vertical. An ordinary man, about 38, short light brown hair flat on one side from sleep, patchy stubble, reading glasses pushed up on his head, tired but friendly eyes, uneven skin tone, visible pores, faded grey t-shirt with a small coffee stain near the collar. He stands in a normal lived-in kitchen at 7 in the morning, phone propped against the toaster at chest height, framed from mid-chest up, slightly off-centre. Window light from the left, a child's lunchbox open on the counter, a cereal box, a kid's drawing on the fridge, everything in focus, no background blur. Relaxed neutral expression, mouth closed, looking into the lens, both hands resting on the counter. Phone-camera look: mild compression, auto exposure, flat everyday colours. No beauty filter, no studio light, no readable text, no logos.
```

---

## 4. Reference sheets (Nano Banana 3)

### Character sheet (attach `char_dad_master.jpg`)

```
Character reference sheet of the exact person in the attached photo. Six clearly separated panels on a plain light grey background: full-body front, full-body side, full-body back, face front, face profile, face three-quarter. Same face, hairline, build and outfit in every panel. Soft even light, relaxed neutral expression, natural skin texture, no retouching. No text, no labels.
```

### Product sheet (attach a REAL photo of the real bag)

```
Product reference sheet of the exact product in the attached photo. Four clearly separated views on a plain white background, in one row: front, three-quarter angle, side, and top-down. Same shape, colours, label, text and proportions in every view. Soft even light. No extra text, no captions, no arrows, no hands.
```

---

## 5. Video prompt (Seedance 2.5)

**Attach:**
- **@Image 1:** `char_dad_master.jpg` (as a reference, not as the first frame)
- **@Image 2:** the product sheet

Replace `{bag description}` with a short, true description from your photo, for example "one clear green silicone bag with a press seal along the top".

```
@Image 1 is the exact man, his t-shirt, the kitchen and the light. @Image 2 shows the exact product from four angles: {bag description}.

Realistic phone video, vertical 9:16, the phone is propped against the toaster. One continuous static shot, no cuts, no zoom. Open on the same framing as @Image 1. A sandwich is already inside the bag, lying open on the counter.

He talks to the lens like he is telling a friend, a little tired, small pauses. On "these" he picks the bag up with both hands and holds it at chest height, facing the camera. On "seal it" he presses the seal shut with his thumbs. On "Done" he drops it into the lunchbox. The bag stays one single bag, same size, same colour, never changes.

He says exactly this, nothing added:
"Okay, so every morning I used to run out of sandwich bags. Like, every single morning. Now I just use these. Fill it, seal it, wash it tonight. Done."

At the end he holds still for half a second.

Phone-camera look, flat everyday colours, sharp background. His natural voice, phone mic, quiet kitchen room tone. No music, no on-screen text, no subtitles, no logos.
```

---

## 6. Generating it

- Draft at **480p** first. The guide lists Seedance 2.5 at $0.09 a second, about $0.90 for 10 seconds (December 2026). Check the current price on VidLab.
- Render at full quality only after you approve a draft.

---

## 7. Check the clip (ChatGPT or Claude, clip attached)

```
Watch this ad as a sceptical viewer.
Script it was supposed to say: "Okay, so every morning I used to run out of sandwich bags. Like, every single morning. Now I just use these. Fill it, seal it, wash it tonight. Done."
Report with timestamps:
1) Any word that was added, dropped or changed.
2) Realism breaks: hands, teeth, eyes, skin, the product's shape or label, background changes.
3) Anything that reads as an ad instead of a person talking.
Then give me one change to the prompt, the smallest one that fixes the worst problem.
```

Also check by hand:
- **Seal:** does his thumb press the seal shut, or does the bag warp?
- **Sandwich:** does it stay inside the bag?
- **Frame rate:** is it 30 or 60 fps?

Label the ad as AI wherever the platform requires it.

---

## 8. Research: one real example from online

**Source:** [Motion ad library, Stasher](https://motionapp.com/library/stasher), an ad breakdown of a real reusable-bag ad by the brand Stasher. I read a search summary of this page, not the video itself. Watch the ad yourself before relying on these notes.

What the summary says about its structure:
- **First line / tone:** the creator sounds fed up about plastic waste.
- **On screen in the first second:** the creator holds **two plastic bags** in hand.
- **How the product shows up:** the same reusable bags are shown in several uses: meal prep, school lunches, the freezer, leftovers.
- **Style:** a mix of UGC and polished commercial shots.

**What we take:** the opening idea of starting on the *problem object* in hand (the plastic bags) before the product appears.
**What we don't take:** Stasher's words, brand name, product, or claims (such as their seal, warranty or "replaces X bags" numbers). Our sample product makes no claims.

**Placeholder image:** `product_placeholder.png` in this folder is a simple drawing made in code (a green bag with a sandwich inside), free to use for practice. Replace it with a real photo for a real ad.

**Product photo:** I found no free stock photo of a silicone bag. If you want a free photo for practice, search pexels.com or unsplash.com for "silicone food bag" and check each photo's license. Don't use photos from brand or shop pages: they are copyrighted.

---

## 9. Variant from the research: open on the problem object

Changes **one thing only**: the opening action. Same character, same product sheet, same script A.

Attach: **@Image 1** = `char_dad_master.jpg`, **@Image 2** = product sheet.

```
@Image 1 is the exact man, his t-shirt, the kitchen and the light. @Image 2 shows the exact product from four angles: {bag description}.

Realistic phone video, vertical 9:16, the phone is propped against the toaster. One continuous static shot, no cuts, no zoom. Open on the same framing as @Image 1, but he is already holding an empty cardboard box of plastic sandwich bags upside down. The reusable bag, with a sandwich inside, lies open on the counter.

On "Okay" he shakes the empty box once, then drops it out of frame on "every single morning". On "these" he picks the reusable bag up with both hands and holds it at chest height, facing the camera. On "seal it" he presses the seal shut with his thumbs. On "Done" he drops it into the lunchbox. The bag stays one single bag, same size, same colour, never changes.

He says exactly this, nothing added:
"Okay, so every morning I used to run out of sandwich bags. Like, every single morning. Now I just use these. Fill it, seal it, wash it tonight. Done."

At the end he holds still for half a second.

Phone-camera look, flat everyday colours, sharp background. His natural voice, phone mic, quiet kitchen room tone. No music, no on-screen text, no subtitles, no readable text on the box, no logos.
```

Draft both the base (section 5) and this variant at 480p, then compare. Since only the opening changed, any difference in results comes from the opening.
