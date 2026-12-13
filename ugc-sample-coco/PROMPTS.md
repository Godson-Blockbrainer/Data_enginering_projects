# AI UGC sample: Coco by Chanel, sold by Majestic Roobee

**This is a practice sample.** The person, the moment and the scripts are made up. Majestic Roobee is set up as a shop that sells the real Coco by Chanel perfume.

**Before you use any of this for real:**
- Coco and Chanel are Chanel's trademarks. The ad must not suggest that Chanel made it or approves of it.
- Use a real photo of the real bottle. Never let the model draw it.
- Don't make claims about the scent, such as how long it lasts or what it smells like.
- Label the ad as AI.
- Check Meta and TikTok rules for reseller and luxury-brand ads before you spend money.
- The model names and prices come from the guide. Check them on VidLab before you spend.

---

## 1. Brief

| | |
|---|---|
| Brand (shop) | majesticroobee (spoken as "Majestic Roobee") |
| Product | Coco by Chanel, the real perfume, sold by the shop |
| Who it's for | A woman, about 28, who goes out straight after work |
| The moment | She's late for dinner and grabs her perfume on the way out |
| On screen | The real bottle in her hand. She sprays her wrist, then her neck |
| Length | 10 seconds, about 30 words |
| Claims | None about the scent. No reviews, no numbers |

---

## 2. Scripts (10 seconds each)

**Version A** (28 words): action-led, used in the base video
> Okay, so, quick one. I'm walking out the door for dinner and almost forgot my Coco by Chanel. Got it from Majestic Roobee. One spray here, one here. Done.

**Version B** (27 words): relatable opener
> You know when you're running late and just grab whatever? Yeah, not anymore. Coco by Chanel, from Majestic Roobee. Wrist, neck, and I'm out. Honestly, so easy.

**Version C** (27 words): "it finally arrived" opener
> Okay, so I finally got the Coco by Chanel I kept talking about. Ordered it from Majestic Roobee, and it's here. I'm actually so happy right now.

**Street interview** (used in variant 3)
> Interviewer: Okay, what perfume are you wearing right now?
> Her: Oh, this? It's Coco by Chanel. Got it from Majestic Roobee, actually. Here.

---

## 3. Character photo (Nano Banana 3)

Generate a few and keep only one. Save it as `char_woman_master.jpg`.

```
A frame from a real phone video, front camera, vertical. An ordinary woman, about 28, shoulder-length dark hair slightly frizzy at the ends, a few flyaway hairs, light makeup, small mole on her right cheek, uneven skin tone, visible pores. She wears a plain black blazer over a white t-shirt, a little creased from the workday. She stands in a normal lived-in bedroom in the evening, phone propped on a dresser at chest height, framed from mid-chest up, slightly off-centre. Warm light from a bedside lamp on the left, an unmade bed and a chair with clothes on it behind her, everything in focus, no background blur. Relaxed neutral expression, mouth closed, looking into the lens, both hands resting on the dresser. Phone-camera look: mild compression, auto exposure, flat everyday colours. No beauty filter, no studio light, no text, no logos.
```

### Interviewer photo (only for variant 3)

```
A frame from a real phone video, vertical. An ordinary man, about 30, short curly black hair, light stubble, uneven skin tone, visible pores, plain grey hoodie with a small creased collar. He stands on a normal city pavement in the early evening, holding a small handheld microphone at chest height, framed from mid-chest up, slightly off-centre. Shop fronts and people walking past behind him, everything in focus, no background blur. Relaxed friendly expression, mouth closed, looking just off the lens. Phone-camera look: mild compression, auto exposure, flat everyday colours. No beauty filter, no studio light, no readable text, no logos.
```

---

## 4. Reference sheets (Nano Banana 3)

### Character sheet (attach the character photo)

```
Character reference sheet of the exact person in the attached photo. Six clearly separated panels on a plain light grey background: full-body front, full-body side, full-body back, face front, face profile, face three-quarter. Same face, hairline, build and outfit in every panel. Soft even light, relaxed neutral expression, natural skin texture, no retouching. No text, no labels.
```

### Product sheet (attach a REAL photo of the real bottle)

```
Product reference sheet of the exact product in the attached photo. Four clearly separated views on a plain white background, in one row: front, three-quarter angle, side, and top-down. Same shape, colours, label, text and proportions in every view. Soft even light. No extra text, no captions, no arrows, no hands.
```

---

## 5. Base video (Seedance 2.5)

Attach: **@Image 1** = character photo, **@Image 2** = product sheet.
Replace `{bottle description}` with a short, true description taken from your photo.

```
@Image 1 is the exact woman, her blazer, the bedroom and the light. @Image 2 shows the exact product from four angles: {bottle description}.

Realistic phone video, vertical 9:16, the phone is propped on the dresser. One continuous static shot, no cuts, no zoom. Open on the same framing as @Image 1.

She talks to the lens like she is telling a friend, a little rushed because she is late. On "Coco by Chanel" she picks the bottle up from the dresser with her right hand and holds it at chest height, label facing the camera. On "One spray here" she sprays once on her left wrist. On "one here" she sprays once on the side of her neck. She puts the bottle down on "Done". The bottle stays one single bottle, same size, same label, never changes.

She says exactly this, nothing added:
"Okay, so, quick one. I'm walking out the door for dinner and almost forgot my Coco by Chanel. Got it from Majestic Roobee. One spray here, one here. Done."

At the end she holds still for half a second.

Phone-camera look, flat everyday colours, sharp background. Her natural voice, phone mic, quiet bedroom room tone. No music, no on-screen text, no subtitles, no logos other than the bottle label.
```

---

## 6. Base video with a performance reference (Seedance 2.5)

Attach: **@Image 1** = character photo, **@Image 2** = product sheet, **@Video 1** = 5–15 s of a real person talking casually to a propped phone.

Prepare @Video 1 first: trim it to the talking part, mute it, and pick one with a casual, slightly rushed energy. The uploaded seconds are billed too.

```
@Image 1 is the exact woman, her blazer, the bedroom and the light. @Image 2 shows the exact product from four angles: {bottle description}. @Video 1 is only a performance reference: copy the way that person talks to the camera, the rhythm, the small pauses, the head and face movement. Do not copy their face, voice, room, clothes or words.

Realistic phone video, vertical 9:16, the phone is propped on the dresser. One continuous static shot, no cuts, no zoom. Open on the same framing as @Image 1.

On "Coco by Chanel" she picks the bottle up with her right hand and holds it at chest height, label facing the camera. On "One spray here" she sprays once on her left wrist. On "one here" she sprays once on the side of her neck. She puts it down on "Done". The bottle stays one single bottle, same size, same label, never changes.

She says exactly this, nothing added:
"Okay, so, quick one. I'm walking out the door for dinner and almost forgot my Coco by Chanel. Got it from Majestic Roobee. One spray here, one here. Done."

Her own natural voice, phone mic, quiet room tone. No music, no on-screen text, no subtitles, no logos other than the bottle label.
```

---

## 7. Variants (each changes ONE thing)

### Variant 1: first line (script B)

Attach: @Image 1 = character photo, @Image 2 = product sheet.

```
@Image 1 is the exact woman, her blazer, the bedroom and the light. @Image 2 shows the exact product from four angles: {bottle description}.

Realistic phone video, vertical 9:16, the phone is propped on the dresser. One continuous static shot, no cuts, no zoom. Open on the same framing as @Image 1.

On "Coco by Chanel" she picks the bottle up with her right hand and holds it at chest height, label facing the camera. On "Wrist" she sprays once on her left wrist. On "neck" she sprays once on the side of her neck. She puts it down on "I'm out". The bottle stays one single bottle, same size, same label, never changes.

She says exactly this, nothing added:
"You know when you're running late and just grab whatever? Yeah, not anymore. Coco by Chanel, from Majestic Roobee. Wrist, neck, and I'm out. Honestly, so easy."

At the end she holds still for half a second.
Phone-camera look, flat everyday colours, sharp background. Her natural voice, phone mic, quiet room tone. No music, no on-screen text, no subtitles, no logos other than the bottle label.
```

### Variant 2: opening action (she walks into frame)

Attach: @Image 1 = character photo, @Image 2 = product sheet.

```
@Image 1 is the exact woman, her blazer, the bedroom and the light. @Image 2 shows the exact product from four angles: {bottle description}.

Realistic phone video, vertical 9:16, the phone is propped on the dresser. One continuous static shot, no cuts, no zoom. The clip opens on the same room and framing as @Image 1 but empty, with the bottle standing on the dresser. In the first second she hurries into frame from the right, putting on an earring, and stops at the dresser.

On "Coco by Chanel" she picks the bottle up with her right hand and holds it at chest height, label facing the camera. On "One spray here" she sprays once on her left wrist. On "one here" she sprays once on the side of her neck. She puts it down on "Done". The bottle stays one single bottle, same size, same label, never changes.

She says exactly this, nothing added:
"Okay, so, quick one. I'm walking out the door for dinner and almost forgot my Coco by Chanel. Got it from Majestic Roobee. One spray here, one here. Done."

At the end she holds still for half a second.
Phone-camera look, flat everyday colours, sharp background. Her natural voice, phone mic, quiet room tone. No music, no on-screen text, no subtitles, no logos other than the bottle label.
```

### Variant 3: format (street interview)

Attach: @Video 1 = muted clip of a real street interview, @Image 1 = character photo, @Image 2 = interviewer photo, @Image 3 = product sheet.

```
@Video 1 is the format reference: copy the camera setup, framing, lighting and the way people in it behave. Do not copy the people, their voices or their words.
@Image 1 is the exact woman and her blazer. @Image 2 is the interviewer. @Image 3 shows the exact product from four angles: {bottle description}.

A casual street interview on a city pavement in the early evening. One continuous handheld shot, vertical 9:16. The interviewer holds a small mic toward her.

The interviewer says exactly: "Okay, what perfume are you wearing right now?"
She says exactly: "Oh, this? It's Coco by Chanel. Got it from Majestic Roobee, actually. Here."
On "this?" she takes the bottle out of her bag and holds it with the label to the camera. The bottle stays one single bottle, same size, same label, never changes.

Natural voices, street sound in the background. No music, no on-screen text, no subtitles, no logos other than the bottle label.
```

---

## 8. Check every clip (ChatGPT or Claude, clip attached)

```
Watch this ad as a sceptical viewer.
Script it was supposed to say: {paste script}
Report with timestamps:
1) Any word that was added, dropped or changed.
2) Realism breaks: hands, teeth, eyes, skin, the product's shape or label, background changes.
3) Anything that reads as an ad instead of a person talking.
Then give me one change to the prompt, the smallest one that fixes the worst problem.
```

Also check by hand:
- Is "Majestic Roobee" pronounced right?
- Does the bottle label stay exactly the same in every frame? If not, cut to real footage of the bottle.
- Does the spray mist look real? If not, cut the spray moments or use real footage.
- What is the frame rate? Phone footage is 30 or 60 fps.

---

## 9. Tracking table

Draft everything at 480p first. Render only the winner at full quality.

| Variant | What changed | Cost (480p draft) | Date posted | Link | Views | Clicks | Sales |
|---|---|---|---|---|---|---|---|
| Base (A) | n/a | | | | | | |
| Base + performance ref | Added @Video 1 | | | | | | |
| 1 | First line (script B) | | | | | | |
| 2 | Opening action (walks in) | | | | | | |
| 3 | Format (street interview) | | | | | | |
