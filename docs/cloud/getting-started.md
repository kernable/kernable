# Getting started

kernable Cloud is by invitation. This page takes you from the invitation's mail to your first
project.

## 1. Create your account

Open the link in your invitation's mail. It shows the address you were invited with; choose your
name and a password of 12 characters at least. The link works once and expires after the days
the mail names.

Your account comes with a **personal organization**, owned by you. If an organization invited you instead, you
join that organization as well.

## 2. Add a second factor

An owner of an organization acts only with a second factor. Set one up before anything else:

- an authenticator app (TOTP), in the console under **Account**, or
- a passkey, in the console under **Account**.

From then on, signing in asks for it. If something needs it while your session has not proved
it yet, the console asks for the code right there.

## 3. Sign in from your terminal

The `kernable` CLI talks to kernable Cloud at `https://api.kernable.cloud`:

```sh
kernable cloud login
```

It shows a code and a page. Open the page in any browser, sign in (with your second factor), and
approve the code. The CLI keeps its own session in your system's keychain.

```sh
kernable cloud whoami
```

## 4. Before your organization's first project

An organization needs three things before its first project:

```sh
kernable cloud organizations accept-terms <organization> --company "<your company>" --business
kernable cloud organizations verify-payment <organization>   # billing: prints a payment page to open
```

and a verified email, which your invitation already proved. kernable Cloud is for businesses
only: the organization's owner accepts the [terms](https://kernable.cloud/terms/), with the
[data processing agreement](https://kernable.cloud/dpa/), for the company named, and confirms
with `--business` acting for it (in the console: **Terms** on the organization's page). The
[privacy policy](https://kernable.cloud/privacy/) says what kernable keeps about you. On the payment page (Stripe), the
organization's owner subscribes: €149 a month, excluding VAT, with your VAT ID if you have one
([prices](/cloud/operate#usage-and-prices)). In the console, the same is **Set up billing** on the organization's page.
`kernable cloud whoami` lists what is still missing for each organization.

## 5. Your first project

```sh
kernable cloud projects create shop
```

A project is your organization's record that your kernels link to. Set its root key on its page (the
content of your `root.pub`), then [link your kernels](/cloud/link-kernels).
