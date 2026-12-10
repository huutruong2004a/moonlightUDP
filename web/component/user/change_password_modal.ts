import { getCurrentLanguage, getTranslations } from "../../i18n"
import { InputComponent } from "../input"
import { FormModal } from "../modal/form"
import { showNotification } from "../notification"

export class ChangePasswordModal extends FormModal<{ password: string }> {
    private header: HTMLElement = document.createElement("h2")
    private newPassword: InputComponent
    private confirmPassword: InputComponent

    constructor() {
        super()
        const i = getTranslations(getCurrentLanguage()).changePassword

        this.header.innerText = i.header

        this.newPassword = new InputComponent("newPassword", "password", i.newPassword, {
            formRequired: true
        })

        this.confirmPassword = new InputComponent("confirmPassword", "password", i.confirmPassword, {
            formRequired: true
        })
    }

    reset(): void {
        this.newPassword.reset()
        this.confirmPassword.reset()
    }

    submit(): { password: string } | null {
        const i = getTranslations(getCurrentLanguage()).changePassword
        const password = this.newPassword.getValue()
        const confirm = this.confirmPassword.getValue()

        if (!password) {
            showNotification(i.failed, "error")
            return null
        }
        if (password !== confirm) {
            showNotification(i.mismatch, "error")
            return null
        }

        return { password }
    }

    mountForm(form: HTMLFormElement): void {
        form.appendChild(this.header)
        this.newPassword.mount(form)
        this.confirmPassword.mount(form)
    }
}
